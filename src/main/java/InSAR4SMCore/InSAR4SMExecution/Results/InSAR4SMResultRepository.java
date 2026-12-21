package InSAR4SMCore.InSAR4SMExecution.Results;

import InSAR4SMCore.InSAR4SMExecution.Configuration
        .InSAR4SMExecutionConfiguration.SatelliteMission;

import InSAR4SMCore.InSAR4SMExecution.Results
        .InSAR4SMResult.SoilMoistureStatistics;

import InSAR4SMCore.InSAR4SMExecution.Results.InSAR4SMResult.SampleKind;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.stereotype.Repository;

import jakarta.annotation.PostConstruct;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.util.*;

@Repository
public class InSAR4SMResultRepository {

    private final JdbcTemplate jdbc;

    private final TransactionTemplate transaction;

    public InSAR4SMResultRepository(
            @Value("${spring.datasource.url}")
            String managementUrl,

            @Value("${insar4sm.results.datasource.url:}")
            String resultsUrl,

            @Value("${spring.datasource.username}")
            String username,

            @Value("${spring.datasource.password}")
            String password) {

        String url = resultsUrl.isBlank()
                ? managementUrl.replaceFirst(
                "/insar4sm_management(?=\\?|$)",
                "/insar4sm_results")
                : resultsUrl;

        if (!url.matches(
                "jdbc:postgresql://[^?]+/insar4sm_results(?:\\?.*)?")) {

            throw new IllegalArgumentException(
                    "Results JDBC URL must target insar4sm_results."
            );
        }

        var ds = new DriverManagerDataSource(
                url,
                username,
                password
        );

        jdbc = new JdbcTemplate(ds);

        transaction = new TransactionTemplate(
                new DataSourceTransactionManager(ds)
        );
    }

    @PostConstruct
    public void initialize() {

        jdbc.execute("""
                CREATE TABLE IF NOT EXISTS soil_moisture_results (

                    id UUID PRIMARY KEY,

                    job_id UUID NOT NULL,

                    aoi_id BIGINT NOT NULL,

                    aoi_code TEXT NOT NULL,

                    execution_id TEXT NOT NULL,

                    processing_attempt_id TEXT NOT NULL,

                    satellite_mission TEXT NOT NULL,

                    track_id TEXT NOT NULL,

                    target_date DATE NOT NULL,

                    historical_start_date DATE NOT NULL,

                    historical_end_date DATE NOT NULL,

                    minimum_dry_acquisitions INTEGER NOT NULL
                        CHECK(minimum_dry_acquisitions BETWEEN 2 AND 5),

                    acquisition_date TIMESTAMPTZ NOT NULL,

                    output_format TEXT NOT NULL,

                    relative_path TEXT NOT NULL,

                    coordinate_reference_system TEXT,

                    measurement_unit TEXT,

                    size_bytes BIGINT NOT NULL
                        CHECK(size_bytes > 0),

                    sha256 TEXT NOT NULL,

                    image_id TEXT NOT NULL,

                    algorithm_version TEXT,

                    generated_at TIMESTAMPTZ NOT NULL,

                    validated_at TIMESTAMPTZ NOT NULL,

                    registered_at TIMESTAMPTZ NOT NULL,

                    UNIQUE(
                        job_id,
                        aoi_id,
                        processing_attempt_id,
                        relative_path
                    )
                )
                """);

        jdbc.execute("""
                ALTER TABLE soil_moisture_results
                    DROP CONSTRAINT IF EXISTS soil_moisture_results_minimum_dry_acquisitions_check,
                    ADD CONSTRAINT soil_moisture_results_minimum_dry_acquisitions_check
                        CHECK (minimum_dry_acquisitions BETWEEN 2 AND 5)
                """);

        jdbc.execute("""
                CREATE TABLE IF NOT EXISTS soil_moisture_daily (
                    aoi_id BIGINT NOT NULL CHECK (aoi_id > 0),
                    aoi_code TEXT NOT NULL,
                    acquisition_date DATE NOT NULL,
                    sm_mean DOUBLE PRECISION NOT NULL,
                    observation_count BIGINT NOT NULL CHECK (observation_count > 0),
                    measurement_unit TEXT NOT NULL,
                    PRIMARY KEY (aoi_id, acquisition_date)
                )
                """);
        jdbc.execute("""
                CREATE TABLE IF NOT EXISTS soil_moisture_contribution_ledger (
                    job_id UUID NOT NULL,
                    aoi_id BIGINT NOT NULL,
                    acquisition_date DATE NOT NULL,
                    PRIMARY KEY (job_id, aoi_id, acquisition_date)
                )
                """);
        // Preserve historical global aggregates; new contributions retain job provenance.
        jdbc.execute("""
                CREATE TABLE IF NOT EXISTS soil_moisture_daily_job (
                    job_id UUID NOT NULL,
                    aoi_id BIGINT NOT NULL CHECK (aoi_id > 0),
                    aoi_code TEXT NOT NULL,
                    acquisition_date DATE NOT NULL,
                    sm_mean DOUBLE PRECISION NOT NULL,
                    observation_count BIGINT NOT NULL CHECK (observation_count > 0),
                    measurement_unit TEXT NOT NULL,
                    PRIMARY KEY (job_id, aoi_id, acquisition_date)
                )
                """);

        initializeStatisticsColumns();

        initializeIndexes();
    }

    /** Commit one contribution per logical job/AOI/UTC day, atomically. */
    public int saveDailyContributions(List<InSAR4SMResult.DailyContribution> contributions) {
        var snapshot = new ArrayList<>(List.copyOf(contributions));
        var keys = new HashSet<List<Object>>();
        for (var c : snapshot) {
            if (!keys.add(List.of(c.jobId(), c.aoiId(), c.acquisitionDate()))) {
                throw new IllegalArgumentException("Multiple contributions for one logical run/day; consolidate first.");
            }
        }
        snapshot.sort(Comparator.comparingLong(InSAR4SMResult.DailyContribution::aoiId)
                .thenComparing(InSAR4SMResult.DailyContribution::acquisitionDate)
                .thenComparing(InSAR4SMResult.DailyContribution::jobId));
        return Objects.requireNonNull(transaction.execute(status -> {
            int inserted = 0;
            for (var c : snapshot) {
                int claimed = jdbc.update("""
                        INSERT INTO soil_moisture_contribution_ledger(job_id,aoi_id,acquisition_date)
                        VALUES (?,?,?) ON CONFLICT DO NOTHING
                        """, c.jobId(), c.aoiId(), c.acquisitionDate());
                if (claimed == 0) continue;
                int updated = jdbc.update("""
                        INSERT INTO soil_moisture_daily AS d
                            (aoi_id,aoi_code,acquisition_date,sm_mean,observation_count,measurement_unit)
                        VALUES (?,?,?,?,1,?)
                        ON CONFLICT (aoi_id,acquisition_date) DO UPDATE SET
                            sm_mean = d.sm_mean * (d.observation_count::double precision /
                                (d.observation_count + 1)) + EXCLUDED.sm_mean /
                                (d.observation_count + 1),
                            observation_count = d.observation_count + 1
                        WHERE d.measurement_unit = EXCLUDED.measurement_unit
                          AND d.aoi_code = EXCLUDED.aoi_code
                        """, c.aoiId(), c.aoiCode(), c.acquisitionDate(), c.mean(), c.measurementUnit());
                if (updated != 1) throw new IllegalStateException("Conflicting aggregate unit or AOI code.");
                jdbc.update("""
                        INSERT INTO soil_moisture_daily_job
                            (job_id,aoi_id,aoi_code,acquisition_date,sm_mean,observation_count,measurement_unit)
                        VALUES (?,?,?,?,?,1,?)
                        """, c.jobId(), c.aoiId(), c.aoiCode(), c.acquisitionDate(),
                        c.mean(), c.measurementUnit());
                inserted++;
            }
            return inserted;
        }));
    }

    public List<InSAR4SMResult.DailyAggregate> findDailyAggregates(
            long aoiId, LocalDate from, LocalDate to, int limit, int offset) {
        return findDailyAggregates(null, aoiId, from, to, limit, offset);
    }

    public List<InSAR4SMResult.DailyAggregate> findDailyAggregates(
            UUID jobId, long aoiId, LocalDate from, LocalDate to, int limit, int offset) {
        if (aoiId <= 0 || (from != null && to != null && from.isAfter(to))) {
            throw new IllegalArgumentException("Invalid AOI or date range.");
        }
        StringBuilder sql = new StringBuilder("SELECT * FROM " +
                (jobId == null ? "soil_moisture_daily" : "soil_moisture_daily_job") + " WHERE aoi_id=?");
        List<Object> args = new ArrayList<>();
        args.add(aoiId);
        if (jobId != null) { sql.append(" AND job_id=?"); args.add(jobId); }
        if (from != null) { sql.append(" AND acquisition_date>=?"); args.add(from); }
        if (to != null) { sql.append(" AND acquisition_date<=?"); args.add(to); }
        sql.append(" ORDER BY acquisition_date DESC LIMIT ? OFFSET ?");
        args.add(bounded(limit));
        args.add(Math.max(0, offset));
        return jdbc.query(sql.toString(), (rs, row) -> new InSAR4SMResult.DailyAggregate(
                rs.getLong("aoi_id"), rs.getString("aoi_code"),
                rs.getObject("acquisition_date", LocalDate.class), rs.getDouble("sm_mean"),
                rs.getLong("observation_count"), rs.getString("measurement_unit")), args.toArray());
    }

    public record DailyAoi(long aoiId, String aoiCode, LocalDate firstAcquisitionDate,
                           LocalDate lastAcquisitionDate, long dailyCount) {}

    public List<DailyAoi> findDailyAois(List<Long> ids, LocalDate from, LocalDate to,
                                        int limit, int offset) {
        return findDailyAois(null, ids, from, to, limit, offset);
    }

    public List<DailyAoi> findDailyAois(UUID jobId, List<Long> ids, LocalDate from, LocalDate to,
                                        int limit, int offset) {
        // null means no geographic restriction; an empty selection matches nothing.
        if (ids != null && ids.isEmpty()) return List.of();
        if (from != null && to != null && from.isAfter(to)) {
            throw new IllegalArgumentException("Invalid date range.");
        }
        StringBuilder sql = new StringBuilder("""
                SELECT aoi_id, aoi_code, MIN(acquisition_date) AS first_day,
                       MAX(acquisition_date) AS last_day, COUNT(*) AS daily_count
                FROM soil_moisture_daily d
                WHERE TRUE
                """);
        List<Object> args = new ArrayList<>();
        if (ids != null) {
            StringJoiner selected = new StringJoiner(",", "{", "}");
            for (Long id : ids) {
                if (id == null || id <= 0) throw new IllegalArgumentException("Invalid AOI ID.");
                selected.add(id.toString());
            }
            sql.append(" AND d.aoi_id = ANY(CAST(? AS bigint[]))");
            args.add(selected.toString());
        }
        // Job membership comes from the permanent contribution ledger, including older jobs.
        // Dates and counts below always describe the global daily aggregates.
        if (jobId != null) {
            sql.append("""
                     AND EXISTS (SELECT 1 FROM soil_moisture_contribution_ledger l
                                 WHERE l.job_id = ? AND l.aoi_id = d.aoi_id)
                    """);
            args.add(jobId);
        }
        if (from != null) {
            sql.append(" AND acquisition_date >= ?");
            args.add(from);
        }
        if (to != null) {
            sql.append(" AND acquisition_date <= ?");
            args.add(to);
        }
        sql.append(" GROUP BY aoi_id, aoi_code ORDER BY aoi_code, aoi_id LIMIT ? OFFSET ?");
        args.add(bounded(limit) + 1);
        args.add(Math.max(0, offset));
        return jdbc.query(sql.toString(), (rs, row) -> new DailyAoi(
                rs.getLong("aoi_id"), rs.getString("aoi_code"),
                rs.getObject("first_day", LocalDate.class),
                rs.getObject("last_day", LocalDate.class),
                rs.getLong("daily_count")), args.toArray());
    }

    public long countDailyAggregates() {
        return queryCount("SELECT COUNT(*) FROM soil_moisture_daily");
    }

    public long countDailyAggregateAois() {
        return queryCount("SELECT COUNT(DISTINCT aoi_id) FROM soil_moisture_daily");
    }

    private void initializeStatisticsColumns() {

        jdbc.execute("""
                ALTER TABLE soil_moisture_results

                ADD COLUMN IF NOT EXISTS
                    sm_mean DOUBLE PRECISION,

                ADD COLUMN IF NOT EXISTS
                    sm_minimum DOUBLE PRECISION,

                ADD COLUMN IF NOT EXISTS
                    sm_maximum DOUBLE PRECISION,

                ADD COLUMN IF NOT EXISTS
                    sm_median DOUBLE PRECISION,

                ADD COLUMN IF NOT EXISTS
                    sm_standard_deviation DOUBLE PRECISION,

                ADD COLUMN IF NOT EXISTS
                    total_pixel_count BIGINT,

                ADD COLUMN IF NOT EXISTS
                    valid_pixel_count BIGINT,

                ADD COLUMN IF NOT EXISTS
                    statistics_calculated_at TIMESTAMPTZ,

                ADD COLUMN IF NOT EXISTS
                    sample_kind TEXT NOT NULL DEFAULT 'UNKNOWN'
                """);
    }

    private void initializeIndexes() {

        jdbc.execute("""
                CREATE INDEX IF NOT EXISTS idx_sm_aoi_date

                ON soil_moisture_results(
                    aoi_id,
                    acquisition_date DESC,
                    id
                )
                """);

        jdbc.execute("""
                CREATE INDEX IF NOT EXISTS idx_sm_job

                ON soil_moisture_results(
                    job_id,
                    aoi_id,
                    id
                )
                """);

        jdbc.execute("""
                CREATE INDEX IF NOT EXISTS idx_sm_mission_date

                ON soil_moisture_results(
                    satellite_mission,
                    acquisition_date DESC
                )
                """);

        jdbc.execute("""
                CREATE INDEX IF NOT EXISTS idx_sm_aoi_code

                ON soil_moisture_results(aoi_code)
                """);

        jdbc.execute("""
                CREATE INDEX IF NOT EXISTS idx_sm_acquisition_date

                ON soil_moisture_results(
                    acquisition_date DESC,
                    id
                )
                """);
    }

    public List<InSAR4SMResult> saveAll(
            List<InSAR4SMResult> results) {

        List<InSAR4SMResult> snapshot =
                List.copyOf(results);

        return Objects.requireNonNull(
                transaction.execute(status -> {

                    List<InSAR4SMResult> saved =
                            new ArrayList<>();

                    for (InSAR4SMResult result : snapshot) {

                        saved.add(saveInternal(result));
                    }

                    return List.copyOf(saved);
                })
        );
    }

    public InSAR4SMResult save(
            InSAR4SMResult result) {

        Objects.requireNonNull(result);

        return saveAll(
                List.of(result)
        ).getFirst();
    }

    private InSAR4SMResult saveInternal(
            InSAR4SMResult r) {

        if (r.satelliteMission() != SatelliteMission.NISAR) {
            throw new IllegalArgumentException("Only NISAR results are supported.");
        }
        SoilMoistureStatistics s =
                r.statistics();

        jdbc.update("""
                INSERT INTO soil_moisture_results (

                    id,
                    job_id,
                    aoi_id,
                    aoi_code,
                    execution_id,
                    processing_attempt_id,
                    satellite_mission,
                    track_id,
                    target_date,
                    historical_start_date,
                    historical_end_date,
                    minimum_dry_acquisitions,
                    acquisition_date,
                    output_format,
                    relative_path,
                    coordinate_reference_system,
                    measurement_unit,
                    size_bytes,
                    sha256,
                    image_id,
                    algorithm_version,
                    generated_at,
                    validated_at,
                    registered_at,

                    sm_mean,
                    sm_minimum,
                    sm_maximum,
                    sm_median,
                    sm_standard_deviation,
                    total_pixel_count,
                    valid_pixel_count,
                    statistics_calculated_at,
                    sample_kind

                ) VALUES (

                    ?, ?, ?, ?, ?, ?, ?, ?,

                    ?, ?, ?, ?, ?, ?, ?, ?,

                    ?, ?, ?, ?, ?, ?, ?, ?,

                    ?, ?, ?, ?, ?, ?, ?, ?, ?

                )

                ON CONFLICT (
                    job_id,
                    aoi_id,
                    processing_attempt_id,
                    relative_path
                )

                DO NOTHING
                """,

                r.id(),
                r.jobId(),
                r.aoiId(),
                r.aoiCode(),

                r.executionId(),
                r.processingAttemptId(),
                r.satelliteMission().name(),

                r.trackId(),
                r.targetDate(),
                r.historicalStartDate(),
                r.historicalEndDate(),
                r.minimumDryAcquisitions(),

                toTimestamp(r.acquisitionDate()),
                r.outputFormat(),
                r.relativePath(),

                r.coordinateReferenceSystem(),
                r.measurementUnit(),

                r.sizeBytes(),
                r.sha256(),
                r.imageId(),
                r.algorithmVersion(),

                toTimestamp(r.generatedAt()),
                toTimestamp(r.validatedAt()),
                toTimestamp(r.registeredAt()),

                s == null ? null : s.mean(),

                s == null ? null : s.minimum(),

                s == null ? null : s.maximum(),

                s == null ? null : s.median(),

                s == null ? null : s.standardDeviation(),

                s == null ? null : s.totalPixelCount(),

                s == null ? null : s.validPixelCount(),

                s == null
                        ? null
                        : toTimestamp(s.calculatedAt()),

                s == null ? SampleKind.UNKNOWN.name() : s.sampleKind().name()
        );

        InSAR4SMResult existing =
                jdbc.queryForObject("""
                        SELECT *

                        FROM soil_moisture_results

                        WHERE job_id = ?

                        AND satellite_mission = 'NISAR'

                        AND aoi_id = ?

                        AND processing_attempt_id = ?

                        AND relative_path = ?
                        """,

                        MAPPER,

                        r.jobId(),

                        r.aoiId(),

                        r.processingAttemptId(),

                        r.relativePath()
                );

        validateImmutableResult(
                existing,
                r
        );

        if (existing.statistics() == null
                && r.statistics() != null) {

            saveStatistics(
                    existing.id(),
                    r.statistics()
            );

            existing = findById(
                    existing.id()
            ).orElseThrow();
        }

        if (r.statistics() != null
                && !sameStatistics(
                existing.statistics(),
                r.statistics()
        )) {

            throw new IllegalStateException(
                    "Conflicting soil moisture statistics."
            );
        }

        return existing;
    }

    private void validateImmutableResult(
            InSAR4SMResult existing,
            InSAR4SMResult incoming) {

        if (existing == null

                || !existing.sha256()
                .equals(incoming.sha256())

                || !existing.trackId()
                .equals(incoming.trackId())

                || !sameTimestamp(
                existing.acquisitionDate(),
                incoming.acquisitionDate())

                || !existing.imageId()
                .equals(incoming.imageId())

                || existing.satelliteMission()
                != incoming.satelliteMission()

                || !existing.targetDate()
                .equals(incoming.targetDate())

                || !existing.historicalStartDate()
                .equals(incoming.historicalStartDate())

                || !existing.historicalEndDate()
                .equals(incoming.historicalEndDate())

                || existing.minimumDryAcquisitions()
                != incoming.minimumDryAcquisitions()

                || !existing.executionId()
                .equals(incoming.executionId())

                || !existing.aoiCode()
                .equals(incoming.aoiCode())

                || !existing.outputFormat()
                .equals(incoming.outputFormat())

                || existing.sizeBytes()
                != incoming.sizeBytes()

                || !Objects.equals(
                existing.measurementUnit(),
                incoming.measurementUnit())

                || !Objects.equals(
                existing.coordinateReferenceSystem(),
                incoming.coordinateReferenceSystem())

                || !Objects.equals(
                existing.algorithmVersion(),
                incoming.algorithmVersion())) {

            throw new IllegalStateException(
                    "Conflicting immutable result registration."
            );
        }
    }

    public InSAR4SMResult saveStatistics(
            UUID resultId,
            SoilMoistureStatistics statistics) {

        Objects.requireNonNull(resultId);

        Objects.requireNonNull(statistics);

        return Objects.requireNonNull(
                transaction.execute(status -> {

                    InSAR4SMResult existing =
                            jdbc.query("""
                                    SELECT *

                                    FROM soil_moisture_results

                                    WHERE id = ?

                        AND satellite_mission = 'NISAR'

                                    FOR UPDATE
                                    """,

                                            MAPPER,

                                            resultId

                                    ).stream()
                                    .findFirst()
                                    .orElseThrow(() ->
                                            new IllegalArgumentException(
                                                    "Result not found."
                                            )
                                    );

                    if (existing.measurementUnit() == null
                            || existing.measurementUnit().isBlank()) {

                        throw new IllegalStateException(
                                "Result measurement unit is missing."
                        );
                    }

                    if (statistics.calculatedAt()
                            .isAfter(existing.registeredAt())) {

                        throw new IllegalArgumentException(
                                "Statistics calculation cannot "
                                        + "follow result registration under the current model."
                        );
                    }

                    if (existing.statistics() != null) {

                        if (!sameStatistics(
                                existing.statistics(),
                                statistics)) {

                            throw new IllegalStateException(
                                    "Existing statistics cannot "
                                            + "be overwritten."
                            );
                        }

                        return existing;
                    }

                    jdbc.update("""
                            UPDATE soil_moisture_results

                            SET sm_mean = ?,

                                sm_minimum = ?,

                                sm_maximum = ?,

                                sm_median = ?,

                                sm_standard_deviation = ?,

                                total_pixel_count = ?,

                                valid_pixel_count = ?,

                                statistics_calculated_at = ?,

                                sample_kind = ?

                            WHERE id = ?

                        AND satellite_mission = 'NISAR'

                            AND statistics_calculated_at IS NULL
                            """,

                            statistics.mean(),

                            statistics.minimum(),

                            statistics.maximum(),

                            statistics.median(),

                            statistics.standardDeviation(),

                            statistics.totalPixelCount(),

                            statistics.validPixelCount(),

                            toTimestamp(
                                    statistics.calculatedAt()
                            ),

                            statistics.sampleKind().name(),

                            resultId
                    );

                    return findById(resultId)
                            .orElseThrow();
                })
        );
    }

    public Optional<InSAR4SMResult> findById(
            UUID id) {

        Objects.requireNonNull(id);

        return jdbc.query("""
                SELECT *

                FROM soil_moisture_results

                WHERE id = ?

                        AND satellite_mission = 'NISAR'
                """,

                MAPPER,

                id

        ).stream().findFirst();
    }

    public List<InSAR4SMResult> findByJob(
            UUID jobId,
            int limit,
            int offset) {

        Objects.requireNonNull(jobId);

        return jdbc.query("""
                SELECT *

                FROM soil_moisture_results

                WHERE job_id = ?

                        AND satellite_mission = 'NISAR'

                ORDER BY
                    aoi_id,
                    acquisition_date DESC,
                    id

                LIMIT ? OFFSET ?
                """,

                MAPPER,

                jobId,

                bounded(limit),

                Math.max(0, offset)
        );
    }

    public List<InSAR4SMResult> findByAoi(
            long aoiId,
            SatelliteMission mission,
            int limit,
            int offset) {

        if (mission == null) {

            return jdbc.query("""
                    SELECT *

                    FROM soil_moisture_results

                    WHERE aoi_id = ?

                        AND satellite_mission = 'NISAR'

                    ORDER BY
                        acquisition_date DESC,
                        id

                    LIMIT ? OFFSET ?
                    """,

                    MAPPER,

                    aoiId,

                    bounded(limit),

                    Math.max(0, offset)
            );
        }

        return jdbc.query("""
                SELECT *

                FROM soil_moisture_results

                WHERE aoi_id = ?

                        AND satellite_mission = 'NISAR'

                AND satellite_mission = ?

                ORDER BY
                    acquisition_date DESC,
                    id

                LIMIT ? OFFSET ?
                """,

                MAPPER,

                aoiId,

                mission.name(),

                bounded(limit),

                Math.max(0, offset)
        );
    }

    public List<InSAR4SMResult> findAll(
            int limit,
            int offset) {

        return jdbc.query("""
                SELECT *

                FROM soil_moisture_results
                WHERE satellite_mission = 'NISAR'

                ORDER BY
                    acquisition_date DESC,
                    id

                LIMIT ? OFFSET ?
                """,

                MAPPER,

                bounded(limit),

                Math.max(0, offset)
        );
    }

    public record ResultFilter(

            Long aoiId,

            String aoiCode,

            SatelliteMission satelliteMission,

            UUID jobId,

            Instant acquisitionFrom,

            Instant acquisitionTo,

            boolean onlyWithStatistics

    ) {

        public ResultFilter {

            if (aoiId != null && aoiId <= 0) {

                throw new IllegalArgumentException(
                        "AOI ID must be positive."
                );
            }

            if (acquisitionFrom != null
                    && acquisitionTo != null

                    && acquisitionFrom.isAfter(
                    acquisitionTo)) {

                throw new IllegalArgumentException(
                        "Invalid acquisition date range."
                );
            }
        }
    }

    private record FilterQuery(
            String whereClause,
            List<Object> parameters) {
    }

    private FilterQuery buildFilter(
            ResultFilter filter) {

        Objects.requireNonNull(filter);

        StringBuilder where =
                new StringBuilder(" WHERE satellite_mission = 'NISAR' ");

        List<Object> parameters =
                new ArrayList<>();

        if (filter.aoiId() != null) {

            where.append(" AND aoi_id = ? ");

            parameters.add(filter.aoiId());
        }

        if (filter.aoiCode() != null
                && !filter.aoiCode().isBlank()) {

            where.append(
                    " AND UPPER(aoi_code) = UPPER(?) "
            );

            parameters.add(
                    filter.aoiCode().trim()
            );
        }

        if (filter.satelliteMission() != null) {

            where.append(
                    " AND satellite_mission = ? "
            );

            parameters.add(
                    filter.satelliteMission().name()
            );
        }

        if (filter.jobId() != null) {

            where.append(" AND job_id = ? ");

            parameters.add(filter.jobId());
        }

        if (filter.acquisitionFrom() != null) {

            where.append(
                    " AND acquisition_date >= ? "
            );

            parameters.add(
                    toTimestamp(filter.acquisitionFrom())
            );
        }

        if (filter.acquisitionTo() != null) {

            where.append(
                    " AND acquisition_date <= ? "
            );

            parameters.add(
                    toTimestamp(filter.acquisitionTo())
            );
        }

        if (filter.onlyWithStatistics()) {

            where.append(
                    " AND statistics_calculated_at IS NOT NULL "
            );
        }

        return new FilterQuery(
                where.toString(),
                List.copyOf(parameters)
        );
    }

    public List<InSAR4SMResult> search(
            ResultFilter filter,
            int limit,
            int offset) {

        FilterQuery query =
                buildFilter(filter);

        String sql =
                "SELECT * FROM soil_moisture_results "

                        + query.whereClause()

                        + """
                            ORDER BY
                                acquisition_date DESC,
                                aoi_id,
                                id

                            LIMIT ? OFFSET ?
                            """;

        List<Object> parameters =
                new ArrayList<>(
                        query.parameters()
                );

        parameters.add(bounded(limit));

        parameters.add(Math.max(0, offset));

        return jdbc.query(
                sql,
                MAPPER,
                parameters.toArray()
        );
    }

    public long countResults(
            ResultFilter filter) {

        FilterQuery query =
                buildFilter(filter);

        Long count = jdbc.queryForObject(

                "SELECT COUNT(*) "
                        + "FROM soil_moisture_results "
                        + query.whereClause(),

                Long.class,

                query.parameters().toArray()
        );

        return count == null ? 0L : count;
    }

    public long countResults() {

        return queryCount("""
                SELECT COUNT(*)

                FROM soil_moisture_results
                WHERE satellite_mission = 'NISAR'
                """);
    }

    public long countProcessedAois() {

        return queryCount("""
                SELECT COUNT(DISTINCT aoi_id)

                FROM soil_moisture_results
                WHERE satellite_mission = 'NISAR'
                """);
    }

    public long countProcessedAois(
            SatelliteMission mission) {

        Objects.requireNonNull(mission);

        return queryCount("""
                SELECT COUNT(DISTINCT aoi_id)

                FROM soil_moisture_results

                WHERE satellite_mission = ?
                """,

                mission.name()
        );
    }

    public long countResultsWithStatistics() {

        return queryCount("""
                SELECT COUNT(*)

                FROM soil_moisture_results

                WHERE satellite_mission = 'NISAR' AND statistics_calculated_at IS NOT NULL
                """);
    }

    public long countResultsWithoutStatistics() {

        return queryCount("""
                SELECT COUNT(*)

                FROM soil_moisture_results

                WHERE satellite_mission = 'NISAR' AND statistics_calculated_at IS NULL
                """);
    }

    public long countResultsWithValidPixels() {

        return queryCount("""
                SELECT COUNT(*)

                FROM soil_moisture_results

                WHERE satellite_mission = 'NISAR' AND statistics_calculated_at IS NOT NULL

                AND valid_pixel_count > 0
                """);
    }

    public long countResultsWithValidSamples() {
        return countResultsWithValidPixels();
    }

    public record ResultsSummary(

            long processedAois,

            long availableResults,

            long sentinel1Aois,

            long nisarAois,

            long resultsWithStatistics,

            long resultsWithoutStatistics,

            long resultsWithValidPixels,

            Instant latestAcquisitionDate,

            Instant latestRegisteredAt

    ) {
        public long getResultsWithValidSamples() {
            return resultsWithValidPixels;
        }
    }

    public ResultsSummary getSummary() {

        return jdbc.queryForObject("""
                SELECT

                    COUNT(DISTINCT aoi_id)
                        AS processed_aois,

                    COUNT(*)
                        AS available_results,

                    0::bigint AS sentinel_1_aois,

                    COUNT(DISTINCT aoi_id) FILTER (

                        WHERE satellite_mission = 'NISAR'

                    ) AS nisar_aois,

                    COUNT(*) FILTER (

                        WHERE satellite_mission = 'NISAR' AND statistics_calculated_at IS NOT NULL

                    ) AS results_with_statistics,

                    COUNT(*) FILTER (

                        WHERE satellite_mission = 'NISAR' AND statistics_calculated_at IS NULL

                    ) AS results_without_statistics,

                    COUNT(*) FILTER (

                        WHERE satellite_mission = 'NISAR' AND statistics_calculated_at IS NOT NULL

                        AND valid_pixel_count > 0

                    ) AS results_with_valid_pixels,

                    MAX(acquisition_date)
                        AS latest_acquisition_date,

                    MAX(registered_at)
                        AS latest_registered_at

                FROM soil_moisture_results
                WHERE satellite_mission = 'NISAR'
                """,

                (rs, rowNumber) ->
                        new ResultsSummary(

                                rs.getLong("processed_aois"),

                                rs.getLong("available_results"),

                                rs.getLong("sentinel_1_aois"),

                                rs.getLong("nisar_aois"),

                                rs.getLong(
                                        "results_with_statistics"
                                ),

                                rs.getLong(
                                        "results_without_statistics"
                                ),

                                rs.getLong(
                                        "results_with_valid_pixels"
                                ),

                                toInstant(
                                        rs.getTimestamp(
                                                "latest_acquisition_date"
                                        )
                                ),

                                toInstant(
                                        rs.getTimestamp(
                                                "latest_registered_at"
                                        )
                                )
                        )
        );
    }

    private long queryCount(
            String sql,
            Object... parameters) {

        Long count =
                jdbc.queryForObject(
                        sql,
                        Long.class,
                        parameters
                );

        return count == null ? 0L : count;
    }

    private static boolean sameTimestamp(
            Instant first,
            Instant second) {

        if (first == null || second == null) {

            return first == second;
        }

        return first.getEpochSecond()
                == second.getEpochSecond()

                && first.getNano() / 1000
                == second.getNano() / 1000;
    }

    private static boolean sameStatistics(
            SoilMoistureStatistics first,
            SoilMoistureStatistics second) {

        if (first == null || second == null) {

            return first == second;
        }

        return Objects.equals(
                first.mean(), second.mean())

                && Objects.equals(
                first.minimum(), second.minimum())

                && Objects.equals(
                first.maximum(), second.maximum())

                && Objects.equals(
                first.median(), second.median())

                && Objects.equals(
                first.standardDeviation(),
                second.standardDeviation())

                && first.totalPixelCount()
                == second.totalPixelCount()

                && first.validPixelCount()
                == second.validPixelCount()

                && first.sampleKind() == second.sampleKind();
    }

    private static int bounded(int limit) {

        return Math.max(
                1,
                Math.min(1000, limit)
        );
    }

    private static Timestamp toTimestamp(
            Instant instant) {

        return instant == null
                ? null
                : Timestamp.from(instant);
    }

    private static Instant toInstant(
            Timestamp timestamp) {

        return timestamp == null
                ? null
                : timestamp.toInstant();
    }

    private static final RowMapper<InSAR4SMResult> MAPPER =
            (rs, rowNumber) -> {

                SoilMoistureStatistics statistics = null;

                Instant statisticsCalculatedAt =
                        toInstant(
                                rs.getTimestamp(
                                        "statistics_calculated_at"
                                )
                        );

                if (statisticsCalculatedAt != null) {

                    statistics =
                            new SoilMoistureStatistics(

                                    rs.getObject(
                                            "sm_mean",
                                            Double.class
                                    ),

                                    rs.getObject(
                                            "sm_minimum",
                                            Double.class
                                    ),

                                    rs.getObject(
                                            "sm_maximum",
                                            Double.class
                                    ),

                                    rs.getObject(
                                            "sm_median",
                                            Double.class
                                    ),

                                    rs.getObject(
                                            "sm_standard_deviation",
                                            Double.class
                                    ),

                                    rs.getLong(
                                            "total_pixel_count"
                                    ),

                                    rs.getLong(
                                            "valid_pixel_count"
                                    ),

                                    statisticsCalculatedAt,

                                    SampleKind.valueOf(rs.getString("sample_kind"))
                            );
                }

                return new InSAR4SMResult(

                        rs.getObject("id", UUID.class),

                        rs.getObject("job_id", UUID.class),

                        rs.getLong("aoi_id"),

                        rs.getString("aoi_code"),

                        rs.getString("execution_id"),

                        rs.getString("processing_attempt_id"),

                        SatelliteMission.valueOf(
                                rs.getString("satellite_mission")
                        ),

                        rs.getString("track_id"),

                        rs.getObject(
                                "target_date",
                                LocalDate.class
                        ),

                        rs.getObject(
                                "historical_start_date",
                                LocalDate.class
                        ),

                        rs.getObject(
                                "historical_end_date",
                                LocalDate.class
                        ),

                        rs.getInt("minimum_dry_acquisitions"),

                        toInstant(
                                rs.getTimestamp("acquisition_date")
                        ),

                        rs.getString("output_format"),

                        rs.getString("relative_path"),

                        rs.getString(
                                "coordinate_reference_system"
                        ),

                        rs.getString("measurement_unit"),

                        rs.getLong("size_bytes"),

                        rs.getString("sha256"),

                        rs.getString("image_id"),

                        rs.getString("algorithm_version"),

                        toInstant(
                                rs.getTimestamp("generated_at")
                        ),

                        toInstant(
                                rs.getTimestamp("validated_at")
                        ),

                        toInstant(
                                rs.getTimestamp("registered_at")
                        ),

                        statistics
                );
            };
}
