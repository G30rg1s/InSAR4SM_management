package InSAR4SMCore.InSAR4SMExecution.Results;

import InSAR4SMCore.InSAR4SMExecution.Configuration
        .InSAR4SMExecutionConfiguration.SatelliteMission;

import InSAR4SMCore.InSAR4SMExecution.Processing
        .InSAR4SMProcessingResult;

import InSAR4SMCore.InSAR4SMExecution.Processing
        .InSAR4SMProcessingResult.OutputFile;

import InSAR4SMCore.InSAR4SMExecution.Jobs
        .InSAR4SMExecutionService.PipelineContext;

import InSAR4SMCore.InSAR4SMExecution.Results
        .InSAR4SMResult.SoilMoistureStatistics;

import InSAR4SMCore.InSAR4SMExecution.Results
        .InSAR4SMResultRepository.ResultFilter;

import InSAR4SMCore.InSAR4SMExecution.Results
        .InSAR4SMResultRepository.ResultsSummary;

import InSAR4SMCore.InSAR4SMExecution.Results.InSAR4SMResultRepository.DailyAoi;
import InSAR4SMCore.InSAR4SMWebInterface.DashboardGeography;
import InSAR4SMCore.InSAR4SMWebInterface.DashboardStore;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import InSAR4SMCore.InSAR4SMExecution.Results.InSAR4SMResult.SampleKind;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.*;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.CancellationException;

@Service
public class InSAR4SMResultService {

    private static final String NUTS_SOURCE =
            "GISCO_NUTS_2024";

    private static final String EXCLUDED_REGIONAL_LEVEL =
            "Excluded regional level";

    private static final int SEARCH_BATCH_SIZE = 500;

    private static final ObjectMapper JSON = new ObjectMapper();

    private final InSAR4SMResultRepository repository;

    private final JdbcTemplate managementJdbc;

    private final Path sharedRoot;
    private final DashboardGeography geography;
    private final DashboardStore store;

    public InSAR4SMResultService(
            InSAR4SMResultRepository repository,
            JdbcTemplate managementJdbc,
            DashboardGeography geography,
            DashboardStore store,

            @Value("${insar4sm.execution.management-data-directory:/app/data}")
            String sharedDataDirectory) {

        this.repository = repository;

        this.managementJdbc = managementJdbc;
        this.geography = geography;
        this.store = store;

        this.sharedRoot = Path.of(sharedDataDirectory)
                .toAbsolutePath()
                .normalize();
    }

    public record AdministrativeCoverage(

            long boundaryId,

            String nutsCode,

            String countryCode,

            String name,

            int nutsLevel,

            double intersectionAreaKm2,

            double coveragePercentage

    ) {
    }

    public record ResultDetails(

            InSAR4SMResult result,

            List<AdministrativeCoverage> administrativeCoverage

    ) {

        public ResultDetails {

            Objects.requireNonNull(result);

            administrativeCoverage =
                    List.copyOf(administrativeCoverage);
        }

        public List<AdministrativeCoverage> getNuts1() {

            return administrativeCoverage.stream()
                    .filter(region -> region.nutsLevel() == 1)
                    .toList();
        }

        public List<AdministrativeCoverage> getNuts2() {

            return administrativeCoverage.stream()
                    .filter(region -> region.nutsLevel() == 2)
                    .toList();
        }

        public List<AdministrativeCoverage> getNuts3() {

            return administrativeCoverage.stream()
                    .filter(region -> region.nutsLevel() == 3)
                    .toList();
        }

        public List<String> getCountryCodes() {

            return administrativeCoverage.stream()
                    .map(AdministrativeCoverage::countryCode)
                    .distinct()
                    .sorted()
                    .toList();
        }

        public boolean hasAdministrativeCoverage() {

            return !administrativeCoverage.isEmpty();
        }
    }

    public record GeographicFilter(

            String countryCode,

            String nuts1Code,

            String nuts2Code,

            String nuts3Code

    ) {

        public GeographicFilter {

            countryCode = normalizeCode(countryCode);

            nuts1Code = normalizeCode(nuts1Code);

            nuts2Code = normalizeCode(nuts2Code);

            nuts3Code = normalizeCode(nuts3Code);

            validateCode(countryCode, 2);

            validateCode(nuts1Code, 3);

            validateCode(nuts2Code, 4);

            validateCode(nuts3Code, 5);
        }

        public boolean isEmpty() {

            return countryCode == null

                    && nuts1Code == null

                    && nuts2Code == null

                    && nuts3Code == null;
        }
    }

    public record ResultsPage(

            List<ResultDetails> results,

            long totalResults,

            int limit,

            int offset,

            Instant retrievedAt

    ) {

        public ResultsPage {

            results = List.copyOf(results);

            Objects.requireNonNull(retrievedAt);
        }

        public boolean hasNextPage() {

            return (long) offset + results.size()
                    < totalResults;
        }

        public boolean hasPreviousPage() {

            return offset > 0;
        }
    }

    /*
     * The scientific adapter must validate content and
     * exact input provenance before calling this method.
     */

    public List<InSAR4SMResult> persist(
            PipelineContext context,
            InSAR4SMProcessingResult processing)
            throws IOException {

        return persist(
                context,
                processing,
                Map.of()
        );
    }

    public List<InSAR4SMResult> persist(
            PipelineContext context,
            InSAR4SMProcessingResult processing,
            Map<String, SoilMoistureStatistics> outputStatistics)
            throws IOException {

        Objects.requireNonNull(context);

        Objects.requireNonNull(processing);

        Map<String, SoilMoistureStatistics> statistics =
                Map.copyOf(
                        Objects.requireNonNull(outputStatistics)
                );

        if (!processing.isSuccessful()
                && !processing.isPartiallyCompleted()) {

            throw new IllegalArgumentException(
                    "Only validated successful or partial "
                            + "processing can be registered."
            );
        }

        validateProcessingContext(
                context,
                processing
        );

        if (processing.getSatelliteMission() != SatelliteMission.NISAR) {
            throw new IllegalArgumentException("Only NISAR is supported.");
        }

        String sensor = "NISAR";

        String execution =
                component(processing.getExecutionId());

        String attempt =
                component(processing.getProcessingAttemptId());

        Path expected = Path.of(
                "results",
                component(context.aoiCode()),
                sensor,
                execution,
                attempt
        );

        List<InSAR4SMResult> results =
                new ArrayList<>();

        Set<String> paths =
                new HashSet<>();

        Set<String> consumedStatistics =
                new HashSet<>();

        for (var track : processing.getTrackResults()) {

            if (!track.isSuccessful()

                    && track.status()
                    != InSAR4SMProcessingResult
                    .ProcessingStatus.PARTIALLY_COMPLETED) {

                continue;
            }

            if (track.getDryAcquisitionCount()
                    < processing.getMinimumDryAcquisitions()) {

                throw new IllegalStateException(
                        "Track has insufficient dry acquisitions."
                );
            }

            for (OutputFile file : track.outputFiles()) {

                if (!file.isSoilMoistureResult()
                        || !file.validated()) {

                    continue;
                }

                checkCancellation(context);

                Path relative = Path.of(file.relativePath());
                if (!relative.equals(relative.normalize())
                        || file.relativePath().contains("\\")) {
                    throw new IOException("Invalid output path components.");
                }

                if (relative.isAbsolute()

                        || !relative.startsWith(expected)

                        || relative.equals(expected)) {

                    throw new IllegalArgumentException(
                            "Output lies outside "
                                    + "the processing attempt directory."
                    );
                }

                String normalized =
                        relative.toString()
                                .replace('\\', '/');

                if (!paths.add(normalized)) {

                    throw new IllegalArgumentException(
                            "Duplicate output path."
                    );
                }

                Path real = resolveFile(normalized);

                long size = Files.size(real);

                if (size <= 0
                        || file.sizeBytes() == null
                        || file.sizeBytes() != size) {

                    throw new IOException(
                            "Output size mismatch."
                    );
                }

                String sha = sha256(real);

                if (file.checksum() == null || file.checksum().isBlank()) {
                    throw new IOException("Output checksum is required.");
                } else {

                    String claimed =
                            file.checksum()
                                    .toLowerCase(Locale.ROOT)
                                    .replaceFirst("^sha256:", "");

                    if (!sha.equals(claimed)) {

                        throw new IOException(
                                "Output SHA-256 mismatch."
                        );
                    }
                }

                if (Files.size(real) != size) {

                    throw new IOException(
                            "Output changed during validation."
                    );
                }

                SoilMoistureStatistics fileStatistics =
                        statistics.get(normalized);

                if (fileStatistics != null) {
                    consumedStatistics.add(normalized);
                }

                if ("JSON".equals(file.outputFormat().name())) {
                    SoilMoistureStatistics verified = readJsonStatistics(
                            real, processing, track.trackId(), file);
                    if (fileStatistics != null && (fileStatistics.getValidSampleCount() != verified.getValidSampleCount()
                            || fileStatistics.getTotalSampleCount() != verified.getTotalSampleCount())) {
                        throw new IOException("Supplied statistics do not match output JSON.");
                    }
                    fileStatistics = verified;
                }

                if (Files.size(real) != size || !sha256(real).equals(sha)) {
                    throw new IOException("Output changed during statistics validation.");
                }

                results.add(
                        new InSAR4SMResult(

                                UUID.randomUUID(),

                                context.jobId(),

                                context.aoiId(),

                                context.aoiCode(),

                                execution,

                                attempt,

                                processing.getSatelliteMission(),

                                track.trackId(),

                                processing.getTargetDate(),

                                processing.getHistoricalStartDate(),

                                processing.getHistoricalEndDate(),

                                processing
                                        .getMinimumDryAcquisitions(),

                                file.acquisitionDate(),

                                file.outputFormat().name(),

                                normalized,

                                file.coordinateReferenceSystem(),

                                file.measurementUnit(),

                                size,

                                sha,

                                processing.getImageId(),

                                processing.getAlgorithmVersion(),

                                file.generatedAt(),

                                file.validatedAt(),

                                Instant.now(),

                                fileStatistics
                        )
                );
            }
        }

        if (results.isEmpty()) {

            throw new IllegalStateException(
                    "No validated soil moisture files to persist."
            );
        }

        if (!consumedStatistics.containsAll(
                statistics.keySet())) {

            throw new IllegalArgumentException(
                    "Statistics contain unknown output paths."
            );
        }

        checkCancellation(context);

        // Consolidate acquisitions on the same UTC day into one logical-run contribution.
        Map<LocalDate, List<InSAR4SMResult>> byDay = new TreeMap<>();
        Set<Instant> acquisitions = new HashSet<>();
        for (InSAR4SMResult result : results) {
            if (!"JSON".equals(result.outputFormat())) continue;
            if (!acquisitions.add(result.acquisitionDate())) {
                throw new IOException("Duplicate acquisition in processing output.");
            }
            byDay.computeIfAbsent(result.acquisitionDayUtc(), key -> new ArrayList<>()).add(result);
        }
        if (byDay.isEmpty()) throw new IOException("Validated JSON observations are required.");
        List<InSAR4SMResult.DailyContribution> contributions = new ArrayList<>();
        for (var entry : byDay.entrySet()) {
            double mean = 0;
            long count = 0;
            String unit = entry.getValue().getFirst().measurementUnit();
            for (var result : entry.getValue()) {
                if (!Objects.equals(unit, result.measurementUnit())) {
                    throw new IOException("Inconsistent measurement units for acquisition day.");
                }
                if (result.hasValidSoilMoistureValues()) {
                    count++;
                    mean += (result.statistics().mean() - mean) / count;
                }
            }
            if (count > 0) contributions.add(new InSAR4SMResult.DailyContribution(
                    context.jobId(), context.aoiId(), context.aoiCode(), entry.getKey(), mean, unit));
        }
        checkCancellation(context);
        repository.saveDailyContributions(contributions);
        // Return transient metadata for existing pipeline callers; do not register file paths.
        return List.copyOf(results);
    }

    private static SoilMoistureStatistics readJsonStatistics(
            Path path, InSAR4SMProcessingResult processing,
            String trackId, OutputFile file) throws IOException {

        try (var input = Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS)) {
            JsonNode root = JSON.readTree(input);
            if (root == null || !root.isObject()
                    || root.path("manifestVersion").asInt(-1) != 1) {
                throw new IOException("Invalid soil moisture JSON output.");
            }
            requireJsonText(root, "outputType", "SOIL_MOISTURE");
            requireJsonText(root, "aoiCode", processing.getAoiCode());
            requireJsonText(root, "executionId", processing.getExecutionId());
            requireJsonText(root, "processingAttemptId", processing.getProcessingAttemptId());
            requireJsonText(root, "satelliteMission", processing.getSatelliteMission().name());
            requireJsonText(root, "trackId", trackId);
            requireJsonText(root, "imageId", processing.getImageId());
            requireJsonText(root, "algorithmVersion", processing.getAlgorithmVersion());
            requireJsonText(root, "measurementUnit", file.measurementUnit());
            requireJsonText(root, "targetDate", processing.getTargetDate().toString());
            requireJsonText(root, "historicalStartDate", processing.getHistoricalStartDate().toString());
            requireJsonText(root, "historicalEndDate", processing.getHistoricalEndDate().toString());
            if (root.path("minimumDryAcquisitions").asInt(-1)
                    != processing.getMinimumDryAcquisitions()
                    || !Instant.parse(root.path("acquisitionDate").asText()).equals(file.acquisitionDate())
                    || !Instant.parse(root.path("generatedAt").asText()).equals(file.generatedAt())) {
                throw new IOException("Output JSON chronology or configuration mismatch.");
            }
            requireJsonText(root, "sampleKind", "GRID_POINT");
            JsonNode stats = root.path("statistics");
            JsonNode values = root.path("values");
            if (!stats.isObject() || !values.isArray()) {
                throw new IOException("Missing statistics or grid-point observations.");
            }
            long total = requiredCount(stats, "totalPixelCount");
            long valid = requiredCount(stats, "validPixelCount");
            if (total <= 0 || total != values.size()) {
                throw new IOException("Grid-point count must be positive and match observations.");
            }
            List<Double> observed = new ArrayList<>();
            for (JsonNode value : values) {
                if (Thread.currentThread().isInterrupted()) {
                    throw new java.io.InterruptedIOException("Statistics validation interrupted.");
                }
                if (value.isNull()) continue;
                if (!value.isNumber()) throw new IOException("Invalid grid-point observation.");
                double x = value.doubleValue();
                if (Double.isFinite(x)) observed.add(x);
            }
            if (valid != observed.size()) {
                throw new IOException("Statistics sample counts do not match observations.");
            }
            Instant calculatedAt = Instant.parse(stats.path("calculatedAt").asText());
            if (observed.isEmpty()) return new SoilMoistureStatistics(
                    null, null, null, null, null, total, 0, calculatedAt, SampleKind.GRID_POINT);
            observed.sort(Double::compare);
            double mean = observed.stream().mapToDouble(Double::doubleValue).average().orElseThrow();
            int n = observed.size();
            double median = n % 2 == 0 ? observed.get(n / 2 - 1) / 2 + observed.get(n / 2) / 2
                    : observed.get(n / 2);
            double deviation = Math.sqrt(observed.stream().mapToDouble(x -> (x - mean) * (x - mean)).average().orElseThrow());
            return new SoilMoistureStatistics(mean, observed.getFirst(), observed.getLast(),
                    median, deviation, total, valid, calculatedAt, SampleKind.GRID_POINT);
        } catch (RuntimeException exception) {
            throw new IOException("Invalid soil moisture result metadata.", exception);
        }
    }

    private static void requireJsonText(JsonNode root, String field, String expected)
            throws IOException {
        JsonNode node = root.path(field);
        if (expected == null || !node.isTextual() || !expected.equals(node.textValue())) {
            throw new IOException("Output JSON metadata mismatch: " + field);
        }
    }

    private static long requiredCount(JsonNode root, String field) throws IOException {
        JsonNode node = root.path(field);
        if (!node.isIntegralNumber() || !node.canConvertToLong() || node.longValue() < 0) {
            throw new IOException("Invalid sample count: " + field);
        }
        return node.longValue();
    }

    private static Double nullableNumber(JsonNode root, String field) throws IOException {
        JsonNode node = root.path(field);
        if (node.isNull()) return null;
        if (!node.isNumber() || !Double.isFinite(node.doubleValue())) {
            throw new IOException("Invalid statistic: " + field);
        }
        return node.doubleValue();
    }

    private void validateProcessingContext(
            PipelineContext context,
            InSAR4SMProcessingResult processing) {

        if (!Objects.equals(
                processing.getAoiId(),
                context.aoiId())

                || !context.aoiCode().equals(
                processing.getAoiCode())

                || processing.getSatelliteMission()
                != context.configuration().getSatelliteMission()

                || !context.targetDate().equals(
                processing.getTargetDate())

                || processing.getMinimumDryAcquisitions()
                != context.configuration()
                .getMinimumDryAcquisitions()

                || !context.imageId().equals(
                processing.getImageId())) {

            throw new IllegalArgumentException(
                    "Processing metadata does not match "
                            + "the execution context."
            );
        }
    }

    public InSAR4SMResult registerStatistics(
            UUID resultId,
            SoilMoistureStatistics statistics)
            throws IOException {

        Objects.requireNonNull(resultId);

        Objects.requireNonNull(statistics);

        resolveRegisteredFile(resultId);

        return repository.saveStatistics(
                resultId,
                statistics
        );
    }

    public Optional<InSAR4SMResult> findById(
            UUID id) {

        return repository.findById(
                Objects.requireNonNull(id)
        );
    }

    public Optional<ResultDetails> findDetailsById(
            UUID id) {

        return findById(id)
                .map(this::enrichResult);
    }

    public List<InSAR4SMResult> findByJob(
            UUID jobId,
            int limit,
            int offset) {

        return repository.findByJob(
                Objects.requireNonNull(jobId),
                limit,
                offset
        );
    }

    public List<InSAR4SMResult> findByAoi(
            long aoiId,
            SatelliteMission mission,
            int limit,
            int offset) {

        validateAoiId(aoiId);

        return repository.findByAoi(
                aoiId,
                mission,
                limit,
                offset
        );
    }

    public record DailyAoiPage(List<DailyAoi> items, int limit, int offset, boolean hasNext) {
        public DailyAoiPage {
            items = List.copyOf(items);
        }
    }

    public DailyAoiPage findDailyAois(String countryCode, Long boundaryId, LocalDate from,
                                      LocalDate to, int limit, int offset) throws Exception {
        return findDailyAois(null, countryCode, boundaryId, from, to, limit, offset);
    }

    public DailyAoiPage findDailyAois(UUID jobId, String countryCode, Long boundaryId,
                                      LocalDate from, LocalDate to, int limit, int offset) throws Exception {
        String country = normalizeCode(countryCode);
        validateCode(country, 2);
        if (limit < 1 || limit > 1000 || offset < 0)
            throw new IllegalArgumentException("Invalid page size or offset.");
        if (from != null && to != null && from.isAfter(to))
            throw new IllegalArgumentException("Invalid acquisition date range.");

        List<Long> candidates;
        if (country == null) {
            if (boundaryId != null)
                throw new IllegalArgumentException("Select a country for the administrative boundary.");
            // No geographic restriction; the repository applies the optional job filter.
            candidates = null;
        } else if (boundaryId == null) {
            candidates = store.idsInCountry(geography.countryWkt(country));
        } else {
            if (boundaryId <= 0) throw new IllegalArgumentException("Invalid administrative boundary ID.");
            String administrativeCountry = switch (country) {
                case "GR" -> "EL";
                case "GB" -> "UK";
                default -> country;
            };
            Boolean matches = managementJdbc.queryForObject("""
                    SELECT EXISTS (SELECT 1 FROM administrative_boundaries
                                   WHERE id = ? AND country_code = ?)
                    """, Boolean.class, boundaryId, administrativeCountry);
            if (!Boolean.TRUE.equals(matches))
                throw new IllegalArgumentException("Boundary does not belong to the selected country.");
            candidates = store.idsInAdministrativeBoundary(boundaryId);
        }

        List<DailyAoi> rows = repository.findDailyAois(jobId, candidates, from, to, limit, offset);
        return new DailyAoiPage(rows.subList(0, Math.min(limit, rows.size())),
                limit, offset, rows.size() > limit);
    }

    public List<InSAR4SMResult.DailyAggregate> findDailyAggregates(
            long aoiId, LocalDate from, LocalDate to, int limit, int offset) {
        return findDailyAggregates(null, aoiId, from, to, limit, offset);
    }

    public List<InSAR4SMResult.DailyAggregate> findDailyAggregates(
            UUID jobId, long aoiId, LocalDate from, LocalDate to, int limit, int offset) {
        // Job selection restricts AOI browsing, not the scientific history.
        return repository.findDailyAggregates(aoiId, from, to, limit, offset);
    }

    public long countDailyAggregates() { return repository.countDailyAggregates(); }

    public long countDailyAggregateAois() { return repository.countDailyAggregateAois(); }

    public ResultsSummary getSummary() {

        return repository.getSummary();
    }

    public List<AdministrativeCoverage>
    getAdministrativeCoverage(long aoiId) {

        validateAoiId(aoiId);

        return getAdministrativeCoverage(
                List.of(aoiId)
        ).getOrDefault(
                aoiId,
                List.of()
        );
    }

    public Map<Long, List<AdministrativeCoverage>>
    getAdministrativeCoverage(
            Collection<Long> aoiIds) {

        Objects.requireNonNull(aoiIds);

        List<Long> ids = aoiIds.stream()
                .distinct()
                .toList();

        if (ids.isEmpty()) {

            return Map.of();
        }

        for (Long id : ids) {

            if (id == null) {

                throw new IllegalArgumentException(
                        "AOI ID cannot be null."
                );
            }

            validateAoiId(id);
        }

        Map<Long, List<AdministrativeCoverage>> result =
                new LinkedHashMap<>();

        for (Long id : ids) {

            result.put(
                    id,
                    new ArrayList<>()
            );
        }

        for (int start = 0;
             start < ids.size();
             start += SEARCH_BATCH_SIZE) {

            int end = Math.min(
                    ids.size(),
                    start + SEARCH_BATCH_SIZE
            );

            List<Long> batch =
                    ids.subList(start, end);

            queryAdministrativeCoverage(
                    batch,
                    result
            );
        }

        Map<Long, List<AdministrativeCoverage>> immutable =
                new LinkedHashMap<>();

        result.forEach(
                (id, regions) ->
                        immutable.put(
                                id,
                                List.copyOf(regions)
                        )
        );

        return Collections.unmodifiableMap(
                immutable
        );
    }

    private void queryAdministrativeCoverage(
            List<Long> aoiIds,
            Map<Long, List<AdministrativeCoverage>> destination) {

        String placeholders = String.join(
                ",",
                Collections.nCopies(
                        aoiIds.size(),
                        "?"
                )
        );

        String sql = """

                WITH intersections AS (

                    SELECT

                        a.id AS aoi_id,

                        b.id AS boundary_id,

                        b.source_id AS nuts_code,

                        b.country_code,

                        b.name,

                        b.admin_level AS nuts_level,

                        ST_Area(a.geometry)
                            AS aoi_area,

                        ST_Area(
                            ST_Intersection(
                                a.geometry,
                                b.geometry
                            )
                        ) AS intersection_area

                    FROM aois a

                    JOIN administrative_boundaries b

                        ON a.geometry && b.geometry

                    WHERE a.id IN (%s)

                    AND b.source = ?

                    AND b.admin_level BETWEEN 1 AND 3

                    AND b.administrative_type
                        IS DISTINCT FROM ?

                    AND b.country_code <> 'UK'

                    AND ST_Intersects(
                        a.geometry,
                        b.geometry
                    )

                    AND NOT ST_Touches(
                        a.geometry,
                        b.geometry
                    )
                )

                SELECT

                    aoi_id,

                    boundary_id,

                    nuts_code,

                    country_code,

                    name,

                    nuts_level,

                    intersection_area / 1000000.0
                        AS intersection_area_km2,

                    LEAST(
                        100.0,

                        100.0 * intersection_area
                            / NULLIF(aoi_area, 0)
                    ) AS coverage_percentage

                FROM intersections

                WHERE intersection_area > 0

                AND aoi_area > 0

                ORDER BY

                    aoi_id,

                    nuts_level,

                    coverage_percentage DESC,

                    nuts_code

                """.formatted(placeholders);

        List<Object> parameters =
                new ArrayList<>(aoiIds);

        parameters.add(NUTS_SOURCE);

        parameters.add(EXCLUDED_REGIONAL_LEVEL);

        managementJdbc.query(

                sql,

                rs -> {

                    long aoiId =
                            rs.getLong("aoi_id");

                    AdministrativeCoverage region =
                            new AdministrativeCoverage(

                                    rs.getLong("boundary_id"),

                                    rs.getString("nuts_code"),

                                    rs.getString("country_code"),

                                    rs.getString("name"),

                                    rs.getInt("nuts_level"),

                                    rs.getDouble(
                                            "intersection_area_km2"
                                    ),

                                    rs.getDouble(
                                            "coverage_percentage"
                                    )
                            );

                    destination.get(aoiId)
                            .add(region);
                },

                parameters.toArray()
        );
    }

    public ResultDetails enrichResult(
            InSAR4SMResult result) {

        Objects.requireNonNull(result);

        return new ResultDetails(

                result,

                getAdministrativeCoverage(
                        result.aoiId()
                )
        );
    }

    public List<ResultDetails> enrichResults(
            List<InSAR4SMResult> results) {

        Objects.requireNonNull(results);

        List<Long> aoiIds = results.stream()
                .map(InSAR4SMResult::aoiId)
                .distinct()
                .toList();

        Map<Long, List<AdministrativeCoverage>> coverage =
                getAdministrativeCoverage(aoiIds);

        return results.stream()

                .map(result ->

                        new ResultDetails(

                                result,

                                coverage.getOrDefault(
                                        result.aoiId(),
                                        List.of()
                                )
                        )
                )

                .toList();
    }

    public ResultsPage search(
            ResultFilter resultFilter,
            GeographicFilter geographicFilter,
            int limit,
            int offset) {

        Objects.requireNonNull(resultFilter);

        GeographicFilter geography =
                geographicFilter == null

                        ? new GeographicFilter(
                        null,
                        null,
                        null,
                        null
                )

                        : geographicFilter;

        int safeLimit =
                Math.max(
                        1,
                        Math.min(1000, limit)
                );

        int safeOffset =
                Math.max(0, offset);

        if (geography.isEmpty()) {

            long total =
                    repository.countResults(
                            resultFilter
                    );

            List<InSAR4SMResult> results =
                    repository.search(

                            resultFilter,

                            safeLimit,

                            safeOffset
                    );

            return new ResultsPage(

                    enrichResults(results),

                    total,

                    safeLimit,

                    safeOffset,

                    Instant.now()
            );
        }

        return searchWithGeography(

                resultFilter,

                geography,

                safeLimit,

                safeOffset
        );
    }

    private ResultsPage searchWithGeography(
            ResultFilter resultFilter,
            GeographicFilter geography,
            int limit,
            int offset) {

        List<ResultDetails> selected =
                new ArrayList<>();

        long matched = 0;

        int databaseOffset = 0;

        while (true) {

            if (Thread.currentThread().isInterrupted()) {

                throw new CancellationException(
                        "Results search interrupted."
                );
            }

            List<InSAR4SMResult> batch =
                    repository.search(

                            resultFilter,

                            SEARCH_BATCH_SIZE,

                            databaseOffset
                    );

            if (batch.isEmpty()) {

                break;
            }

            List<ResultDetails> enriched =
                    enrichResults(batch);

            for (ResultDetails details : enriched) {

                if (!matchesGeography(
                        details.administrativeCoverage(),
                        geography)) {

                    continue;
                }

                if (matched >= offset

                        && selected.size() < limit) {

                    selected.add(details);
                }

                matched++;
            }

            if (batch.size() < SEARCH_BATCH_SIZE) {

                break;
            }

            databaseOffset = Math.addExact(
                    databaseOffset,
                    batch.size()
            );
        }

        return new ResultsPage(

                selected,

                matched,

                limit,

                offset,

                Instant.now()
        );
    }

    private boolean matchesGeography(
            List<AdministrativeCoverage> regions,
            GeographicFilter filter) {

        /*
         * Apply all geographic filters to a consistent
         * NUTS hierarchy using the official code prefixes.
         */

        int requiredLevel = 0;

        if (filter.nuts1Code() != null) {

            requiredLevel = 1;
        }

        if (filter.nuts2Code() != null) {

            requiredLevel = 2;
        }

        if (filter.nuts3Code() != null) {

            requiredLevel = 3;
        }

        final int level = requiredLevel;

        return regions.stream()

                .filter(region ->
                        level == 0
                                || region.nutsLevel() == level
                )

                .anyMatch(region ->

                        (filter.countryCode() == null

                                || filter.countryCode()
                                .equalsIgnoreCase(
                                        region.countryCode()
                                ))

                                && matchesPrefix(
                                region.nutsCode(),
                                filter.nuts1Code()
                        )

                                && matchesPrefix(
                                region.nutsCode(),
                                filter.nuts2Code()
                        )

                                && matchesPrefix(
                                region.nutsCode(),
                                filter.nuts3Code()
                        )
                );
    }

    private static boolean matchesPrefix(
            String code,
            String requiredPrefix) {

        return requiredPrefix == null

                || (code != null

                && code.toUpperCase(Locale.ROOT)
                .startsWith(requiredPrefix));
    }

    public List<ResultDetails> findAoiHistory(
            long aoiId,
            SatelliteMission mission,
            int limit,
            int offset) {

        validateAoiId(aoiId);

        List<InSAR4SMResult> results =
                repository.findByAoi(

                        aoiId,

                        mission,

                        limit,

                        offset
                );

        return enrichResults(results);
    }

    /*
     * Resolve an already registered file for an eventual
     * authorized download endpoint.
     */

    public Path resolveRegisteredFile(
            UUID id)
            throws IOException {

        InSAR4SMResult result =
                findById(id)
                        .orElseThrow(() ->
                                new NoSuchElementException(
                                        "Result not found."
                                )
                        );

        Path path = resolveFile(
                result.relativePath()
        );

        if (Files.size(path) != result.sizeBytes()

                || !sha256(path).equals(
                result.sha256())) {

            throw new IOException(
                    "Stored result is no longer intact."
            );
        }

        return path;
    }

    private Path resolveFile(
            String relative)
            throws IOException {

        Path supplied = Path.of(relative);

        if (supplied.isAbsolute()) {

            throw new IOException(
                    "Absolute result path is forbidden."
            );
        }

        Path root =
                sharedRoot.toRealPath();

        Path file =
                root.resolve(supplied)
                        .normalize();

        if (!file.startsWith(
                root.resolve("results"))

                || file.equals(
                root.resolve("results"))) {

            throw new IOException(
                    "Invalid result path."
            );
        }

        Path cursor = root;

        for (Path part : root.relativize(file)) {

            cursor = cursor.resolve(part);

            if (Files.isSymbolicLink(cursor)) {

                throw new IOException(
                        "Symbolic links are not allowed "
                                + "in result paths."
                );
            }
        }

        if (!Files.isRegularFile(
                file,
                LinkOption.NOFOLLOW_LINKS)) {

            throw new IOException(
                    "Result file missing."
            );
        }

        return file;
    }

    private static String component(
            String value) {

        if (value == null

                || !value.matches(
                "[A-Za-z0-9][A-Za-z0-9_-]{0,100}"
        )) {

            throw new IllegalArgumentException(
                    "Invalid result directory component."
            );
        }

        return value;
    }

    private static String sha256(
            Path path)
            throws IOException {

        try {

            MessageDigest digest =
                    MessageDigest.getInstance("SHA-256");

            try (var in = Files.newInputStream(

                    path,

                    LinkOption.NOFOLLOW_LINKS
            )) {

                byte[] buffer =
                        new byte[65536];

                int n;

                while ((n = in.read(buffer)) != -1) {

                    if (Thread.currentThread()
                            .isInterrupted()) {

                        throw new java.io.InterruptedIOException(
                                "Checksum interrupted."
                        );
                    }

                    digest.update(
                            buffer,
                            0,
                            n
                    );
                }
            }

            return HexFormat.of()
                    .formatHex(digest.digest());

        } catch (NoSuchAlgorithmException exception) {

            throw new IllegalStateException(

                    "SHA-256 unavailable.",

                    exception
            );
        }
    }

    private static void validateAoiId(
            long aoiId) {

        if (aoiId <= 0) {

            throw new IllegalArgumentException(
                    "Invalid AOI ID."
            );
        }
    }

    private static String normalizeCode(
            String code) {

        if (code == null || code.isBlank()) {

            return null;
        }

        return code.trim()
                .toUpperCase(Locale.ROOT);
    }

    private static void validateCode(
            String code,
            int expectedLength) {

        if (code == null) {

            return;
        }

        if (code.length() != expectedLength

                || !code.matches(
                "[A-Z]{2}[A-Z0-9]*"
        )) {

            throw new IllegalArgumentException(
                    "Invalid administrative code."
            );
        }
    }

    private static void checkCancellation(
            PipelineContext context) {

        if (context.cancellationRequested()
                .getAsBoolean()

                || Thread.currentThread().isInterrupted()) {

            throw new CancellationException(
                    "Result registration cancelled."
            );
        }
    }
}
