package InSAR4SMCore.InSAR4SMExecution.Jobs;

import InSAR4SMCore.InSAR4SMExecution.Configuration
        .InSAR4SMExecutionConfiguration;
import InSAR4SMCore.InSAR4SMExecution.Configuration
        .InSAR4SMExecutionRequest.ExecutionScope;
import InSAR4SMCore.InSAR4SMExecution.Jobs
        .InSAR4SMAOIExecution.Stage;

import jakarta.annotation.PostConstruct;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.*;
import java.time.*;
import java.util.*;

@Repository
public class InSAR4SMExecutionRepository {

    private final JdbcTemplate db;

    public InSAR4SMExecutionRepository(JdbcTemplate db) {

        this.db = db;
    }

    @PostConstruct
    public void initialize() {

        db.execute("""
                CREATE TABLE IF NOT EXISTS execution_jobs (
                    id uuid PRIMARY KEY,
                    scope text NOT NULL,
                    mission text NOT NULL,
                    date_mode text NOT NULL,
                    fixed_date date,
                    minimum_dry integer NOT NULL
                        CHECK(minimum_dry BETWEEN 2 AND 5),
                    image_id text NOT NULL,
                    status text NOT NULL,
                    created_at timestamptz NOT NULL,
                    started_at timestamptz,
                    updated_at timestamptz NOT NULL,
                    completed_at timestamptz,
                    message text
                )
                """);

        db.execute("""
                ALTER TABLE execution_jobs
                    DROP CONSTRAINT IF EXISTS execution_jobs_minimum_dry_check,
                    ADD CONSTRAINT execution_jobs_minimum_dry_check
                        CHECK (minimum_dry BETWEEN 2 AND 5)
                """);

        db.execute("""
                ALTER TABLE execution_jobs
                    ADD COLUMN IF NOT EXISTS parallel_workers integer
                    NOT NULL DEFAULT 1 CHECK (parallel_workers >= 1)
                """);

        db.execute("""
                ALTER TABLE execution_jobs
                    ADD COLUMN IF NOT EXISTS job_name text
                """);

        db.execute("""
                ALTER TABLE execution_jobs
                    ADD COLUMN IF NOT EXISTS minimum_nisar_coverage_percent
                    double precision NOT NULL DEFAULT 90.0
                    CHECK (minimum_nisar_coverage_percent > 0
                        AND minimum_nisar_coverage_percent <= 100)
                """);

        db.execute("""
                CREATE TABLE IF NOT EXISTS aoi_executions (
                    job_id uuid REFERENCES execution_jobs(id),
                    aoi_id bigint NOT NULL,
                    aoi_code text NOT NULL,
                    seq bigint NOT NULL,
                    status text NOT NULL,
                    stage text NOT NULL,
                    target_date date,
                    started_at timestamptz,
                    updated_at timestamptz NOT NULL,
                    completed_at timestamptz,
                    message text,
                    PRIMARY KEY(job_id,aoi_id),
                    UNIQUE(job_id,seq)
                )
                """);

        db.execute("""
                ALTER TABLE aoi_executions
                    ADD COLUMN IF NOT EXISTS batch_number integer
                    CHECK (batch_number > 0)
                """);

        db.execute("""
                CREATE INDEX IF NOT EXISTS idx_execution_queue
                ON aoi_executions(job_id,status,seq)
                """);
        db.execute("""
                CREATE INDEX IF NOT EXISTS idx_execution_aoi_batch
                ON aoi_executions(job_id,batch_number,seq)
                """);

        db.execute("""
                CREATE TABLE IF NOT EXISTS execution_stage_history (
                    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                    job_id uuid NOT NULL,
                    aoi_id bigint NOT NULL,
                    stage text NOT NULL,
                    status text NOT NULL,
                    recorded_at timestamptz NOT NULL,
                    message text,
                    FOREIGN KEY(job_id,aoi_id)
                        REFERENCES aoi_executions(job_id,aoi_id)
                )
                """);

        db.execute("""
                CREATE INDEX IF NOT EXISTS idx_execution_stage_history
                ON execution_stage_history(job_id,aoi_id,id)
                """);

        db.execute("""
                CREATE TABLE IF NOT EXISTS execution_progress (
                    job_id uuid NOT NULL,
                    aoi_id bigint NOT NULL,
                    stage text NOT NULL,
                    event_status text NOT NULL,
                    track_id text,
                    progress_percent double precision,
                    downloaded_bytes bigint,
                    total_bytes bigint,
                    download_speed_bytes_per_second double precision,
                    elapsed_seconds double precision,
                    message text,
                    recorded_at timestamptz NOT NULL,

                    PRIMARY KEY(job_id,aoi_id),

                    FOREIGN KEY(job_id,aoi_id)
                        REFERENCES aoi_executions(job_id,aoi_id),

                    CHECK (
                        progress_percent IS NULL
                        OR progress_percent BETWEEN 0 AND 100
                    ),

                    CHECK (
                        downloaded_bytes IS NULL
                        OR downloaded_bytes >= 0
                    ),

                    CHECK (
                        total_bytes IS NULL
                        OR total_bytes >= 0
                    ),

                    CHECK (
                        download_speed_bytes_per_second IS NULL
                        OR download_speed_bytes_per_second >= 0
                    ),

                    CHECK (
                        elapsed_seconds IS NULL
                        OR elapsed_seconds >= 0
                    )
                )
                """);

        db.execute("""
                CREATE TABLE IF NOT EXISTS execution_progress_history (
                    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                    job_id uuid NOT NULL,
                    aoi_id bigint NOT NULL,
                    stage text NOT NULL,
                    event_status text NOT NULL,
                    track_id text,
                    progress_percent double precision,
                    downloaded_bytes bigint,
                    total_bytes bigint,
                    download_speed_bytes_per_second double precision,
                    elapsed_seconds double precision,
                    message text,
                    recorded_at timestamptz NOT NULL,

                    FOREIGN KEY(job_id,aoi_id)
                        REFERENCES aoi_executions(job_id,aoi_id)
                )
                """);

        db.execute("""
                CREATE INDEX IF NOT EXISTS idx_execution_progress_history
                ON execution_progress_history(job_id,aoi_id,id)
                """);
        db.execute("""
                CREATE TABLE IF NOT EXISTS execution_batches (
                    batch_id uuid PRIMARY KEY,
                    job_id uuid NOT NULL REFERENCES execution_jobs(id),
                    seed_aoi_id bigint NOT NULL,
                    target_date date NOT NULL,
                    footprint geometry(Polygon,3035) NOT NULL,
                    status text NOT NULL CHECK (status IN
                        ('CREATED','ACQUIRING','READY','PROCESSING',
                         'CLEANUP_PENDING','CLEANED','FAILED')),
                    created_at timestamptz NOT NULL DEFAULT now(),
                    updated_at timestamptz NOT NULL DEFAULT now(),
                    FOREIGN KEY(job_id,seed_aoi_id)
                        REFERENCES aoi_executions(job_id,aoi_id)
                )
                """);
        // Preserve existing batches and give each job stable, increasing batch numbers.
        db.execute("""
                ALTER TABLE execution_batches
                    ADD COLUMN IF NOT EXISTS batch_number integer
                    CHECK (batch_number > 0)
                """);
        db.execute("""
                WITH numbered AS (
                    SELECT b.batch_id,
                        COALESCE((SELECT max(p.batch_number) FROM execution_batches p
                                  WHERE p.job_id=b.job_id),0)
                        + row_number() OVER (
                            PARTITION BY b.job_id ORDER BY b.created_at,b.batch_id
                        ) AS number
                    FROM execution_batches b WHERE b.batch_number IS NULL
                )
                UPDATE execution_batches b SET batch_number=numbered.number
                FROM numbered WHERE b.batch_id=numbered.batch_id
                """);
        db.execute("""
                ALTER TABLE execution_batches
                    ALTER COLUMN batch_number SET NOT NULL
                """);
        db.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS idx_execution_batch_number
                ON execution_batches(job_id,batch_number)
                """);
        // Distinguish an acquired batch from one whose complete membership was
        // committed. This also distinguishes a screened batch with zero members.
        db.execute("""
                ALTER TABLE execution_batches
                    ADD COLUMN IF NOT EXISTS assignments_complete boolean
                    NOT NULL DEFAULT false
                """);
        db.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS idx_execution_open_batch_seed
                ON execution_batches(job_id,seed_aoi_id) WHERE status <> 'CLEANED'
                """);
        db.execute("DROP INDEX IF EXISTS idx_execution_one_open_batch");
        db.execute("""
                DO $$ BEGIN
                    IF to_regclass('aois') IS NOT NULL THEN
                        CREATE INDEX IF NOT EXISTS idx_execution_batch_aoi_geometry
                        ON aois USING gist(geometry);
                    END IF;
                END $$
                """);
    }

    public record ProgressUpdate(
            String stage,
            String eventStatus,
            String trackId,
            Double progressPercent,
            Long downloadedBytes,
            Long totalBytes,
            Double downloadSpeedBytesPerSecond,
            Double elapsedSeconds,
            String message,
            Instant recordedAt) {

        public ProgressUpdate {

            if (stage == null || stage.isBlank()) {

                throw new IllegalArgumentException(
                        "Progress stage is required."
                );
            }

            if (eventStatus == null || eventStatus.isBlank()) {

                throw new IllegalArgumentException(
                        "Progress event status is required."
                );
            }

            validateNonNegative(
                    progressPercent,
                    "Progress percentage"
            );

            if (progressPercent != null
                    && progressPercent > 100.0) {

                throw new IllegalArgumentException(
                        "Progress percentage cannot exceed 100."
                );
            }

            if (downloadedBytes != null && downloadedBytes < 0) {

                throw new IllegalArgumentException(
                        "Downloaded bytes cannot be negative."
                );
            }

            if (totalBytes != null && totalBytes < 0) {

                throw new IllegalArgumentException(
                        "Total bytes cannot be negative."
                );
            }

            validateNonNegative(
                    downloadSpeedBytesPerSecond,
                    "Download speed"
            );

            validateNonNegative(
                    elapsedSeconds,
                    "Elapsed seconds"
            );

            if (recordedAt == null) {

                recordedAt = Instant.now();
            }
        }

        private static void validateNonNegative(
                Double value,
                String name) {

            if (value != null
                    && (!Double.isFinite(value) || value < 0)) {

                throw new IllegalArgumentException(
                        name + " must be finite and non-negative."
                );
            }
        }
    }

    @Transactional
    public void create(
            UUID id,
            ExecutionScope scope,
            InSAR4SMExecutionConfiguration c,
            String image,
            List<Long> ids) {

        Objects.requireNonNull(id);
        Objects.requireNonNull(scope);
        Objects.requireNonNull(c);
        if (scope != ExecutionScope.SELECTED_AOIS) {
            throw new IllegalArgumentException("Only selected AOIs are supported.");
        }

        if (image == null || image.isBlank()) {

            throw new IllegalArgumentException(
                    "Pinned image ID is required."
            );
        }

        db.update("""
                INSERT INTO execution_jobs(
                    id,
                    scope,
                    mission,
                    date_mode,
                    fixed_date,
                    minimum_dry,
                    minimum_nisar_coverage_percent,
                    parallel_workers,
                    job_name,
                    image_id,
                    status,
                    created_at,
                    updated_at
                )
                VALUES (?,?,?,?,?,?,?,?,?,?,'QUEUED',now(),now())
                """,
                id,
                scope.name(),
                c.getSatelliteMission().name(),
                c.getTargetDateMode().name(),
                c.getTargetDate(),
                c.getMinimumDryAcquisitions(),
                c.getMinimumNisarCoveragePercent(),
                c.getParallelWorkers(),
                c.getJobName(),
                image
        );

        if (ids == null || ids.isEmpty()) {

            throw new IllegalArgumentException(
                    "At least one AOI is required."
            );
        }

        long seq = 0;

        for (Long aoi : new LinkedHashSet<>(ids)) {

            if (aoi == null || aoi <= 0) {

                throw new IllegalArgumentException(
                        "Invalid AOI ID."
                );
            }

            int inserted = db.update("""
                    INSERT INTO aoi_executions(
                        job_id,
                        aoi_id,
                        aoi_code,
                        seq,
                        status,
                        stage,
                        updated_at
                    )
                    SELECT
                        ?,
                        id,
                        code,
                        ?,
                        'QUEUED',
                        'QUEUED',
                        now()
                    FROM aois
                    WHERE id=?
                    """,
                    id,
                    ++seq,
                    aoi
            );

            if (inserted != 1) {

                throw new IllegalArgumentException(
                        "Unknown AOI ID: " + aoi
                );
            }
        }

        Long total = db.queryForObject("""
                SELECT count(*)
                FROM aoi_executions
                WHERE job_id=?
                """,
                Long.class,
                id
        );

        if (total == null || total == 0) {

            throw new IllegalArgumentException(
                    "No AOIs available."
            );
        }
    }

    private static Instant instant(
            ResultSet r,
            String field) throws SQLException {

        Timestamp t = r.getTimestamp(field);

        return t == null ? null : t.toInstant();
    }

    private static final String JOB_QUERY = """
            SELECT
                j.*,
                COALESCE(a.total,0) total,
                COALESCE(a.done,0) done,
                COALESCE(a.failed,0) failed,
                COALESCE(a.insufficient,0) insufficient,
                COALESCE(a.cancelled,0) cancelled

            FROM execution_jobs j

            LEFT JOIN LATERAL (
                SELECT
                    count(*) total,
                    count(*) FILTER(
                        WHERE status='COMPLETED'
                    ) done,
                    count(*) FILTER(
                        WHERE status='FAILED'
                    ) failed,
                    count(*) FILTER(
                        WHERE status='INSUFFICIENT_DATA'
                    ) insufficient,
                    count(*) FILTER(
                        WHERE status='CANCELLED'
                    ) cancelled

                FROM aoi_executions
                WHERE job_id=j.id

            ) a ON true
            """;

    private InSAR4SMExecutionJob job(
            ResultSet r,
            int row) throws SQLException {

        var c = new InSAR4SMExecutionConfiguration(
                InSAR4SMExecutionConfiguration.TargetDateMode.valueOf(
                        r.getString("date_mode")
                ),
                r.getObject("fixed_date", LocalDate.class),
                r.getInt("minimum_dry"),
                InSAR4SMExecutionConfiguration.SatelliteMission.valueOf(
                        r.getString("mission")
                )
        );

        c.setMinimumNisarCoveragePercent(r.getDouble("minimum_nisar_coverage_percent"));
        c.setParallelWorkers(r.getInt("parallel_workers"));
        c.setJobName(r.getString("job_name"));

        return new InSAR4SMExecutionJob(
                r.getObject("id", UUID.class),
                ExecutionScope.valueOf(r.getString("scope")),
                c,
                r.getString("image_id"),
                InSAR4SMExecutionStatus.valueOf(
                        r.getString("status")
                ),
                r.getLong("total"),
                r.getLong("done"),
                r.getLong("failed"),
                r.getLong("insufficient"),
                r.getLong("cancelled"),
                instant(r, "created_at"),
                instant(r, "started_at"),
                instant(r, "updated_at"),
                instant(r, "completed_at"),
                r.getString("message")
        );
    }

    public Optional<InSAR4SMExecutionJob> find(UUID id) {

        return db.query(
                JOB_QUERY + " WHERE j.id=?",
                this::job,
                id
        ).stream().findFirst();
    }

    public List<InSAR4SMExecutionJob> list(int limit) {

        validateLimit(limit);

        return db.query(
                JOB_QUERY + """
                         ORDER BY j.created_at DESC
                         LIMIT ?
                        """,
                this::job,
                limit
        );
    }

    private InSAR4SMAOIExecution aoi(
            ResultSet r,
            int row) throws SQLException {

        return new InSAR4SMAOIExecution(
                r.getObject("job_id", UUID.class),
                r.getLong("aoi_id"),
                r.getString("aoi_code"),
                r.getLong("seq"),
                InSAR4SMExecutionStatus.valueOf(
                        r.getString("status")
                ),
                Stage.valueOf(r.getString("stage")),
                r.getObject("target_date", LocalDate.class),
                instant(r, "started_at"),
                instant(r, "updated_at"),
                instant(r, "completed_at"),
                r.getString("message"),
                r.getObject("batch_number", Integer.class)
        );
    }

    public List<InSAR4SMAOIExecution> aois(
            UUID id,
            long after,
            int limit) {

        validatePagination(after, limit);

        return db.query("""
                SELECT *
                FROM aoi_executions
                WHERE job_id=?
                AND seq>?
                ORDER BY seq
                LIMIT ?
                """,
                this::aoi,
                id,
                after,
                limit
        );
    }

    public Optional<InSAR4SMAOIExecution> findAoi(
            UUID id,
            long aoiId) {

        return db.query("""
                SELECT *
                FROM aoi_executions
                WHERE job_id=?
                AND aoi_id=?
                """,
                this::aoi,
                id,
                aoiId
        ).stream().findFirst();
    }

    public Optional<InSAR4SMAOIExecution> next(UUID id) {

        return db.query("""
                SELECT *
                FROM aoi_executions
                WHERE job_id=?
                AND status IN (
                    'QUEUED',
                    'INTERRUPTED',
                    'CREDENTIALS_REQUIRED'
                )
                ORDER BY seq
                LIMIT 1
                """,
                this::aoi,
                id
        ).stream().findFirst();
    }

    public Optional<InSAR4SMAOIExecution> findRunningAoi(
            UUID id) {

        return db.query("""
                SELECT *
                FROM aoi_executions
                WHERE job_id=?
                AND status='RUNNING'
                ORDER BY seq
                LIMIT 1
                """,
                this::aoi,
                id
        ).stream().findFirst();
    }

    public void jobStatus(
            UUID id,
            InSAR4SMExecutionStatus status,
            String message) {

        Objects.requireNonNull(status);

        int updated = db.update("""
                UPDATE execution_jobs

                SET status=?,
                    message=?,
                    updated_at=now(),

                    started_at=CASE
                        WHEN ?='RUNNING'
                        THEN COALESCE(started_at,now())
                        ELSE started_at
                    END,

                    completed_at=CASE
                        WHEN ?
                        THEN COALESCE(completed_at,now())
                        ELSE NULL
                    END

                WHERE id=?
                """,
                status.name(),
                message,
                status.name(),
                status.isTerminal(),
                id
        );

        if (updated != 1) {

            throw new IllegalStateException(
                    "Execution job not found."
            );
        }
    }

    @Transactional
    public void stage(
            UUID id,
            long aoi,
            InSAR4SMExecutionStatus status,
            Stage stage,
            LocalDate date,
            String message) {

        Objects.requireNonNull(status);
        Objects.requireNonNull(stage);

        InSAR4SMAOIExecution previous = db.query("""
                SELECT *
                FROM aoi_executions
                WHERE job_id=?
                AND aoi_id=?
                FOR UPDATE
                """,
                this::aoi,
                id,
                aoi
        ).stream().findFirst().orElseThrow(() ->
                new IllegalStateException(
                        "AOI execution not found."
                )
        );

        if (previous.status().isTerminal()) {

            throw new IllegalStateException(
                    "AOI execution is already terminal."
            );
        }

        boolean stageChanged =
                previous.stage() != stage;

        db.update("""
                UPDATE aoi_executions

                SET status=?,
                    stage=?,
                    target_date=COALESCE(target_date,?),
                    started_at=COALESCE(started_at,now()),
                    updated_at=now(),

                    completed_at=CASE
                        WHEN ?
                        THEN COALESCE(completed_at,now())
                        ELSE NULL
                    END,

                    message=?

                WHERE job_id=?
                AND aoi_id=?
                """,
                status.name(),
                stage.name(),
                date,
                status.isTerminal(),
                message,
                id,
                aoi
        );

        if (stageChanged || previous.status() != status) {

            db.update("""
                    INSERT INTO execution_stage_history(
                        job_id,
                        aoi_id,
                        stage,
                        status,
                        recorded_at,
                        message
                    )
                    VALUES (?,?,?,?,now(),?)
                    """,
                    id,
                    aoi,
                    stage.name(),
                    status.name(),
                    message
            );
        }

        if (stageChanged) {

            clearCurrentProgress(id, aoi);
        }

        db.update("""
                UPDATE execution_jobs
                SET updated_at=now()
                WHERE id=?
                """,
                id
        );
    }

    @Transactional
    public void updateProgress(
            UUID jobId,
            long aoiId,
            ProgressUpdate progress) {

        Objects.requireNonNull(jobId);
        Objects.requireNonNull(progress);

        Boolean running = db.query("""
                SELECT status='RUNNING'
                FROM aoi_executions
                WHERE job_id=?
                AND aoi_id=?
                FOR UPDATE
                """,
                (rs, row) -> rs.getBoolean(1),
                jobId,
                aoiId
        ).stream().findFirst().orElse(false);

        if (!running) {

            return;
        }

        int updated = db.update("""
                INSERT INTO execution_progress(
                    job_id,
                    aoi_id,
                    stage,
                    event_status,
                    track_id,
                    progress_percent,
                    downloaded_bytes,
                    total_bytes,
                    download_speed_bytes_per_second,
                    elapsed_seconds,
                    message,
                    recorded_at
                )
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?)

                ON CONFLICT(job_id,aoi_id)

                DO UPDATE SET
                    stage=EXCLUDED.stage,
                    event_status=EXCLUDED.event_status,
                    track_id=EXCLUDED.track_id,
                    progress_percent=EXCLUDED.progress_percent,
                    downloaded_bytes=EXCLUDED.downloaded_bytes,
                    total_bytes=EXCLUDED.total_bytes,
                    download_speed_bytes_per_second=
                        EXCLUDED.download_speed_bytes_per_second,
                    elapsed_seconds=EXCLUDED.elapsed_seconds,
                    message=EXCLUDED.message,
                    recorded_at=EXCLUDED.recorded_at

                WHERE execution_progress.recorded_at
                    <= EXCLUDED.recorded_at
                """,
                jobId,
                aoiId,
                progress.stage(),
                progress.eventStatus(),
                progress.trackId(),
                progress.progressPercent(),
                progress.downloadedBytes(),
                progress.totalBytes(),
                progress.downloadSpeedBytesPerSecond(),
                progress.elapsedSeconds(),
                progress.message(),
                Timestamp.from(progress.recordedAt())
        );

        if (updated == 0) {

            return;
        }

        db.update("""
                UPDATE aoi_executions
                SET updated_at=now()
                WHERE job_id=?
                AND aoi_id=?
                """,
                jobId,
                aoiId
        );

        db.update("""
                UPDATE execution_jobs
                SET updated_at=now()
                WHERE id=?
                """,
                jobId
        );
    }

    public void recordProgressEvent(
            UUID jobId,
            long aoiId,
            ProgressUpdate progress) {

        Objects.requireNonNull(progress);

        db.update("""
                INSERT INTO execution_progress_history(
                    job_id,
                    aoi_id,
                    stage,
                    event_status,
                    track_id,
                    progress_percent,
                    downloaded_bytes,
                    total_bytes,
                    download_speed_bytes_per_second,
                    elapsed_seconds,
                    message,
                    recorded_at
                )
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                jobId,
                aoiId,
                progress.stage(),
                progress.eventStatus(),
                progress.trackId(),
                progress.progressPercent(),
                progress.downloadedBytes(),
                progress.totalBytes(),
                progress.downloadSpeedBytesPerSecond(),
                progress.elapsedSeconds(),
                progress.message(),
                Timestamp.from(progress.recordedAt())
        );
    }

    public Optional<ProgressUpdate> getCurrentProgress(
            UUID jobId,
            long aoiId) {

        return db.query("""
                SELECT *
                FROM execution_progress
                WHERE job_id=?
                AND aoi_id=?
                """,
                (rs, row) -> new ProgressUpdate(
                        rs.getString("stage"),
                        rs.getString("event_status"),
                        rs.getString("track_id"),
                        rs.getObject(
                                "progress_percent",
                                Double.class
                        ),
                        rs.getObject(
                                "downloaded_bytes",
                                Long.class
                        ),
                        rs.getObject(
                                "total_bytes",
                                Long.class
                        ),
                        rs.getObject(
                                "download_speed_bytes_per_second",
                                Double.class
                        ),
                        rs.getObject(
                                "elapsed_seconds",
                                Double.class
                        ),
                        rs.getString("message"),
                        instant(rs, "recorded_at")
                ),
                jobId,
                aoiId
        ).stream().findFirst();
    }

    public List<Map<String, Object>> progressHistory(
            UUID jobId,
            long aoiId,
            long after,
            int limit) {

        validatePagination(after, limit);

        return db.queryForList("""
                SELECT *
                FROM execution_progress_history
                WHERE job_id=?
                AND aoi_id=?
                AND id>?
                ORDER BY id
                LIMIT ?
                """,
                jobId,
                aoiId,
                after,
                limit
        );
    }

    public void clearCurrentProgress(
            UUID jobId,
            long aoiId) {

        db.update("""
                DELETE FROM execution_progress
                WHERE job_id=?
                AND aoi_id=?
                """,
                jobId,
                aoiId
        );
    }

    public List<Map<String, Object>> history(
            UUID id,
            long aoi,
            long after,
            int limit) {

        validatePagination(after, limit);

        return db.queryForList("""
                SELECT *
                FROM execution_stage_history
                WHERE job_id=?
                AND aoi_id=?
                AND id>?
                ORDER BY id
                LIMIT ?
                """,
                id,
                aoi,
                after,
                limit
        );
    }

    @Transactional
    public void cancelRemaining(UUID id) {

        db.update("""
                WITH cancelled AS (

                    UPDATE aoi_executions

                    SET status='CANCELLED',
                        stage='FINISHED',
                        updated_at=now(),
                        completed_at=now(),
                        message='Cancelled'

                    WHERE job_id=?

                    AND status IN (
                        'QUEUED',
                        'INTERRUPTED',
                        'CREDENTIALS_REQUIRED'
                    )

                    RETURNING job_id,aoi_id
                )

                INSERT INTO execution_stage_history(
                    job_id,
                    aoi_id,
                    stage,
                    status,
                    recorded_at,
                    message
                )

                SELECT
                    job_id,
                    aoi_id,
                    'FINISHED',
                    'CANCELLED',
                    now(),
                    'Cancelled'

                FROM cancelled
                """,
                id
        );

        Long running = db.queryForObject("""
                SELECT count(*)
                FROM aoi_executions
                WHERE job_id=?
                AND status='RUNNING'
                """,
                Long.class,
                id
        );

        if (running != null && running > 0) {

            jobStatus(
                    id,
                    InSAR4SMExecutionStatus.CANCEL_REQUESTED,
                    "Waiting for active AOI cancellation."
            );

        } else {

            jobStatus(
                    id,
                    InSAR4SMExecutionStatus.CANCELLED,
                    "Cancelled"
            );
        }
    }

    @Transactional
    public void recoverInterrupted() {

        db.update("""
                WITH interrupted AS (

                    UPDATE aoi_executions

                    SET status='INTERRUPTED',
                        updated_at=now(),
                        completed_at=NULL,
                        message='Management restarted'

                    WHERE status='RUNNING'

                    RETURNING job_id,aoi_id,stage
                )

                INSERT INTO execution_stage_history(
                    job_id,
                    aoi_id,
                    stage,
                    status,
                    recorded_at,
                    message
                )

                SELECT
                    job_id,
                    aoi_id,
                    stage,
                    'INTERRUPTED',
                    now(),
                    'Management restarted'

                FROM interrupted
                """);

        db.update("""
                UPDATE execution_jobs

                SET status='INTERRUPTED',
                    updated_at=now(),
                    completed_at=NULL,
                    message=
                        'Management restarted; verify old containers before resuming'

                WHERE status IN (
                    'RUNNING',
                    'QUEUED',
                    'PAUSE_REQUESTED',
                    'CANCEL_REQUESTED'
                )
                """);
    }

    /** Requeue failed AOIs without changing completed AOIs or their history.
     * Caller must ensure no worker/container is active for this job.
     */
    @Transactional
    public int requeueFailedAois(UUID jobId) {
        Objects.requireNonNull(jobId);
        String status = db.query("""
                SELECT status FROM execution_jobs WHERE id=? FOR UPDATE
                """, (r, row) -> r.getString(1), jobId)
                .stream().findFirst().orElseThrow(() ->
                        new IllegalArgumentException("Unknown job."));
        if (!Set.of("FAILED", "PARTIALLY_COMPLETED").contains(status)) {
            throw new IllegalStateException("Job is not eligible for failed AOI retry.");
        }
        int count = db.update("""
                WITH retried AS (
                    UPDATE aoi_executions e
                    SET status='QUEUED', stage='QUEUED', started_at=NULL,
                        completed_at=NULL, updated_at=now(), message='Retry requested',
                        batch_number=CASE WHEN EXISTS (
                            SELECT 1 FROM execution_batches b
                            WHERE b.job_id=e.job_id AND b.batch_number=e.batch_number
                              AND b.status <> 'CLEANED'
                        ) THEN e.batch_number ELSE NULL END
                    WHERE e.job_id=? AND e.status='FAILED'
                    RETURNING job_id,aoi_id
                )
                INSERT INTO execution_stage_history(
                    job_id,aoi_id,stage,status,recorded_at,message)
                SELECT job_id,aoi_id,'QUEUED','QUEUED',now(),'Retry requested'
                FROM retried
                """, jobId);
        if (count > 0) {
            db.update("""
                    DELETE FROM execution_progress p USING aoi_executions e
                    WHERE p.job_id=e.job_id AND p.aoi_id=e.aoi_id
                      AND e.job_id=? AND e.status='QUEUED'
                    """, jobId);
            jobStatus(jobId, InSAR4SMExecutionStatus.QUEUED, "Retry requested");
        }
        return count;
    }

    private static void validateLimit(int limit) {

        if (limit <= 0) {

            throw new IllegalArgumentException(
                    "Pagination limit must be positive."
            );
        }
    }

    private static void validatePagination(
            long after,
            int limit) {

        validateLimit(limit);

        if (after < 0) {

            throw new IllegalArgumentException(
                    "Pagination cursor cannot be negative."
            );
        }
    }

    public record BatchRecord(UUID batchId, UUID jobId, long seedAoiId,
                              LocalDate targetDate, String footprintWkt,
                              String status, Instant createdAt, Instant updatedAt,
                              int batchNumber, boolean assignmentsComplete) {}

    private static final String PENDING_STATUSES =
            "('QUEUED','INTERRUPTED','CREDENTIALS_REQUIRED')";

    @Transactional
    public BatchRecord createBatch(UUID batchId, UUID jobId, long seedAoiId,
                                   LocalDate targetDate, String footprintWkt) {
        return createBatchInternal(batchId, jobId, seedAoiId, targetDate, footprintWkt, false);
    }

    @Transactional
    public BatchRecord createPredictiveBatch(UUID batchId, UUID jobId, long seedAoiId,
                                             LocalDate targetDate, String footprintWkt) {
        return createBatchInternal(batchId, jobId, seedAoiId, targetDate, footprintWkt, true);
    }

    private BatchRecord createBatchInternal(UUID batchId, UUID jobId, long seedAoiId,
                                           LocalDate targetDate, String footprintWkt, boolean predictive) {
        Objects.requireNonNull(batchId);
        Objects.requireNonNull(jobId);
        Objects.requireNonNull(targetDate);
        if (seedAoiId <= 0 || footprintWkt == null || footprintWkt.isBlank()) {
            throw new IllegalArgumentException("Invalid batch seed or footprint.");
        }
        // Serialize batch creation for this job, including concurrent predictive requests.
        if (db.query("SELECT id FROM execution_jobs WHERE id=? FOR UPDATE",
                (r, row) -> r.getObject(1, UUID.class), jobId).isEmpty()) {
            throw new IllegalArgumentException("Unknown execution job.");
        }
        var open = findOpenBatches(jobId);
        if ((!predictive && !open.isEmpty()) || (predictive && (open.size() != 1
                || !java.util.Set.of("READY", "PROCESSING").contains(open.getFirst().status())))) {
            throw new IllegalStateException("Batch creation is not permitted in the current state.");
        }
        int inserted = db.update("""
                INSERT INTO execution_batches(batch_id,job_id,seed_aoi_id,
                    target_date,footprint,status,batch_number)
                SELECT ?, e.job_id, e.aoi_id, ?, f.geom, 'CREATED',
                    (SELECT COALESCE(max(b.batch_number),0)+1
                     FROM execution_batches b WHERE b.job_id=e.job_id)
                FROM aoi_executions e JOIN aois a ON a.id=e.aoi_id
                CROSS JOIN (SELECT ST_GeomFromText(?,3035) geom) f
                WHERE e.job_id=? AND e.aoi_id=?
                  AND e.status IN ('QUEUED','INTERRUPTED','CREDENTIALS_REQUIRED','RUNNING')
                  AND e.batch_number IS NULL
                  AND ST_GeometryType(f.geom)='ST_Polygon'
                  AND NOT ST_IsEmpty(f.geom) AND ST_IsValid(f.geom)
                  AND ST_Covers(f.geom,a.geometry)
                """, batchId,targetDate,footprintWkt,jobId,seedAoiId);
        if (inserted != 1) throw new IllegalStateException("Invalid batch footprint or seed.");
        return findOpenBatches(jobId).stream().filter(b -> b.batchId().equals(batchId)).findFirst().orElseThrow();
    }

    public Optional<BatchRecord> findOpenBatch(UUID jobId) {
        return findOpenBatches(jobId).stream().findFirst();
    }

    public List<BatchRecord> findOpenBatches(UUID jobId) {
        return db.query("""
                SELECT *, ST_AsText(footprint) footprint_wkt
                FROM execution_batches WHERE job_id=? AND status <> 'CLEANED'
                ORDER BY created_at,batch_id
                """, (r,row) -> new BatchRecord(r.getObject("batch_id",UUID.class),
                        r.getObject("job_id",UUID.class),r.getLong("seed_aoi_id"),
                        r.getObject("target_date",LocalDate.class),r.getString("footprint_wkt"),
                        r.getString("status"),instant(r,"created_at"),instant(r,"updated_at"),
                        r.getInt("batch_number"), r.getBoolean("assignments_complete")),
                jobId);
    }

    public void updateBatchStatus(UUID jobId, UUID batchId,
                                  InSAR4SMCore.InSAR4SMExecution.Acquisition.InSAR4SMDataBatch.Status status) {
        Objects.requireNonNull(status);
        int updated = db.update("""
                UPDATE execution_batches SET status=?,updated_at=now()
                WHERE job_id=? AND batch_id=? AND status <> 'CLEANED'
                  AND (status <> 'CLEANUP_PENDING' OR ? IN ('CLEANUP_PENDING','CLEANED'))
                  AND (? <> 'CLEANED' OR status='CLEANUP_PENDING')
                """,status.name(),jobId,batchId,status.name(),status.name());
        if (updated != 1) throw new IllegalStateException("Batch status update rejected.");
    }

    public List<InSAR4SMAOIExecution> findBatchCandidates(UUID jobId, UUID batchId,
                                                          long after, int limit) {
        validatePagination(after,limit);
        return db.query("""
                SELECT e.* FROM execution_batches b
                JOIN aois a ON a.geometry && b.footprint
                JOIN aoi_executions e ON e.aoi_id=a.id AND e.job_id=b.job_id
                WHERE b.job_id=? AND b.batch_id=? AND b.status IN ('READY','PROCESSING')
                  AND e.seq>? AND (e.target_date IS NULL OR e.target_date=b.target_date)
                  AND e.status IN %s
                  AND (e.batch_number IS NULL OR e.batch_number=b.batch_number)
                  AND NOT EXISTS (
                      SELECT 1 FROM execution_batches other
                      WHERE other.job_id=e.job_id AND other.seed_aoi_id=e.aoi_id
                        AND other.batch_id<>b.batch_id AND other.status <> 'CLEANED'
                  )
                  AND ST_Intersects(a.geometry,b.footprint)
                ORDER BY e.seq LIMIT ?
                """.formatted(PENDING_STATUSES),this::aoi,jobId,batchId,after,limit);
    }

    public Optional<InSAR4SMAOIExecution> nextOutsideBatch(UUID jobId, UUID batchId) {
        return db.query("""
                SELECT e.* FROM aoi_executions e
                JOIN aois a ON a.id=e.aoi_id
                JOIN execution_batches b ON b.job_id=e.job_id
                WHERE e.job_id=? AND b.batch_id=? AND e.status IN %s
                  AND e.batch_number IS NULL
                  AND NOT ST_Intersects(a.geometry,b.footprint)
                ORDER BY e.seq LIMIT 1
                """.formatted(PENDING_STATUSES),this::aoi,jobId,batchId).stream().findFirst();
    }

    /**
     * Publish all scientifically accepted members of a prepared batch in one
     * transaction, before submitting any processing tasks. Bounding-box
     * candidates alone must never be passed here.
     */
    @Transactional
    public void assignBatchAois(UUID jobId, UUID batchId, Collection<Long> aoiIds) {
        Objects.requireNonNull(jobId);
        Objects.requireNonNull(batchId);
        Objects.requireNonNull(aoiIds);
        var ids = new TreeSet<Long>();
        for (Long aoiId : aoiIds) {
            if (aoiId == null || aoiId <= 0) {
                throw new IllegalArgumentException("Invalid AOI ID.");
            }
            ids.add(aoiId);
        }
        // Serialize classification with batch creation for the same job.
        if (db.query("SELECT id FROM execution_jobs WHERE id=? FOR UPDATE",
                (r, row) -> r.getObject(1, UUID.class), jobId).isEmpty()) {
            throw new IllegalArgumentException("Unknown execution job.");
        }
        if (db.query("""
                SELECT batch_number FROM execution_batches
                WHERE job_id=? AND batch_id=? AND status IN ('READY','PROCESSING')
                  AND NOT assignments_complete
                FOR UPDATE
                """, (r, row) -> r.getInt(1), jobId, batchId).isEmpty()) {
            throw new IllegalStateException("Batch is not ready or membership is already finalized.");
        }
        for (Long aoiId : ids) {
            int updated = db.update("""
                    UPDATE aoi_executions e
                    SET batch_number=b.batch_number,
                        target_date=COALESCE(e.target_date,b.target_date),
                        updated_at=now()
                    FROM execution_batches b
                    WHERE b.job_id=? AND b.batch_id=?
                      AND e.job_id=b.job_id AND e.aoi_id=?
                      AND (e.target_date IS NULL OR e.target_date=b.target_date)
                      AND (e.batch_number IS NULL OR e.batch_number=b.batch_number)
                      AND NOT EXISTS (
                          SELECT 1 FROM execution_batches other
                          WHERE other.job_id=e.job_id AND other.seed_aoi_id=e.aoi_id
                            AND other.batch_id<>b.batch_id AND other.status <> 'CLEANED'
                      )
                      AND (e.status IN ('QUEUED','INTERRUPTED','CREDENTIALS_REQUIRED')
                           OR (e.aoi_id=b.seed_aoi_id AND e.status='RUNNING'))
                    """, jobId, batchId, aoiId);
            if (updated != 1) {
                throw new IllegalStateException("AOI cannot be assigned to this batch: " + aoiId);
            }
        }
        // The flag and all member rows commit together, or all roll back.
        int finalized = db.update("""
                UPDATE execution_batches SET assignments_complete=true, updated_at=now()
                WHERE job_id=? AND batch_id=? AND NOT assignments_complete
                """, jobId, batchId);
        if (finalized != 1) {
            throw new IllegalStateException("Batch membership finalization failed.");
        }
        db.update("UPDATE execution_jobs SET updated_at=now() WHERE id=?", jobId);
    }

    /** Find a new seed after all ready-batch membership has been published.
     * An intersecting AOI that failed the coverage/dry checks may be a new seed.
     */
    public Optional<InSAR4SMAOIExecution> nextUnassignedAoi(UUID jobId) {
        return db.query("""
                SELECT e.* FROM aoi_executions e
                WHERE e.job_id=? AND e.status IN %s AND e.batch_number IS NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM execution_batches b
                      WHERE b.job_id=e.job_id AND b.seed_aoi_id=e.aoi_id
                        AND b.status <> 'CLEANED'
                  )
                ORDER BY e.seq LIMIT 1
                """.formatted(PENDING_STATUSES), this::aoi, jobId).stream().findFirst();
    }

    /** Read previously assigned batch members; only pending members may run. */
    public List<InSAR4SMAOIExecution> findBatchPendingAois(UUID jobId, UUID batchId,
                                                          long after, int limit) {
        validatePagination(after, limit);
        return db.query("""
                SELECT e.* FROM aoi_executions e JOIN execution_batches b
                  ON b.job_id=e.job_id AND b.batch_number=e.batch_number
                WHERE b.job_id=? AND b.batch_id=? AND b.status IN ('READY','PROCESSING')
                  AND b.assignments_complete
                  AND e.seq>? AND e.status IN %s
                ORDER BY e.seq LIMIT ?
                """.formatted(PENDING_STATUSES), this::aoi, jobId, batchId, after, limit);
    }

    public String createBatchFootprint(long seedAoiId, double expansionMeters) {
        if (seedAoiId <= 0 || !Double.isFinite(expansionMeters) || expansionMeters < 0) {
            throw new IllegalArgumentException("Invalid batch footprint parameters.");
        }
        return db.query("""
                SELECT ST_AsText(ST_Expand(geometry,?)) FROM aois WHERE id=?
                """,(r,row)->r.getString(1),expansionMeters,seedAoiId).stream().findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unknown seed AOI."));
    }

    public String batchFootprintGeoJson(UUID jobId, UUID batchId) {
        return db.query("""
                SELECT ST_AsGeoJSON(ST_Transform(footprint,4326), 15)
                FROM execution_batches WHERE job_id=? AND batch_id=?
                """,(r,row)->r.getString(1),jobId,batchId).stream().findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unknown batch."));
    }
}
