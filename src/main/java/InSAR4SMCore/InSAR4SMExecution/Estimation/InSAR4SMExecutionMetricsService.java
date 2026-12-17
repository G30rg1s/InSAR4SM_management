package InSAR4SMCore.InSAR4SMExecution.Estimation;

import org.springframework.stereotype.Service;
import org.springframework.jdbc.core.JdbcTemplate;
import jakarta.annotation.PostConstruct;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import InSAR4SMCore.InSAR4SMExecution.Estimation.InSAR4SMExecutionMetrics.Phase;
import InSAR4SMCore.InSAR4SMExecution.Estimation.InSAR4SMExecutionMetrics.Outcome;

/** Thread-safe, bounded timing history for execution estimates. */
@Service
public class InSAR4SMExecutionMetricsService {
    private static final int MAX_SAMPLES_PER_PHASE = 16384;
    private final Map<Phase, ArrayDeque<InSAR4SMExecutionMetrics>> history = new EnumMap<>(Phase.class);

    private final JdbcTemplate jdbc;

    public InSAR4SMExecutionMetricsService(JdbcTemplate jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    @PostConstruct
    public void initialize() {
        jdbc.execute("""
                CREATE TABLE IF NOT EXISTS execution_timing_statistics (
                    phase TEXT PRIMARY KEY,
                    sample_count BIGINT NOT NULL CHECK (sample_count > 0),
                    total_seconds DOUBLE PRECISION NOT NULL CHECK (total_seconds > 0)
                )
                """);
    }

    public final class Timer {
        private final UUID jobId, batchId;
        private final Long aoiId;
        private final Phase phase;
        private final Instant startedAt = Instant.now();
        private final long startedNanos = System.nanoTime();
        private final AtomicBoolean finished = new AtomicBoolean();

        private Timer(UUID jobId, UUID batchId, Long aoiId, Phase phase) {
            this.jobId = Objects.requireNonNull(jobId);
            this.batchId = Objects.requireNonNull(batchId);
            this.aoiId = aoiId;
            this.phase = Objects.requireNonNull(phase);
            boolean batchPhase = phase == Phase.BATCH_ACQUISITION || phase == Phase.BATCH_CLEANUP;
            if (batchPhase != (aoiId == null) || (aoiId != null && aoiId <= 0))
                throw new IllegalArgumentException("Invalid metric scope.");
        }

        public InSAR4SMExecutionMetrics finish(Outcome outcome) {
            Objects.requireNonNull(outcome);
            if (!finished.compareAndSet(false, true))
                throw new IllegalStateException("Timer already finished.");
            var metric = new InSAR4SMExecutionMetrics(jobId, batchId, aoiId, phase,
                    startedAt, Instant.now(), System.nanoTime() - startedNanos, outcome);
            record(metric);
            return metric;
        }
    }

    public Timer start(UUID jobId, UUID batchId, Long aoiId, Phase phase) {
        return new Timer(jobId, batchId, aoiId, phase);
    }

    public synchronized void record(InSAR4SMExecutionMetrics metric) {
        Objects.requireNonNull(metric);
        if (metric.isSuccessfulSample()) {
            jdbc.update("""
                    INSERT INTO execution_timing_statistics AS t
                        (phase, sample_count, total_seconds) VALUES (?, 1, ?)
                    ON CONFLICT (phase) DO UPDATE SET
                        sample_count = t.sample_count + 1,
                        total_seconds = t.total_seconds + EXCLUDED.total_seconds
                    """, metric.phase().name(), metric.elapsedSeconds());
        }
        var samples = history.computeIfAbsent(metric.phase(), key -> new ArrayDeque<>());
        if (samples.size() >= MAX_SAMPLES_PER_PHASE) samples.removeFirst();
        samples.addLast(metric);
    }

    public synchronized List<InSAR4SMExecutionMetrics> snapshot(Phase phase) {
        Objects.requireNonNull(phase);
        var samples = history.get(phase);
        return samples == null ? List.of() : List.copyOf(samples);
    }

    public record PhaseStatistics(long sampleCount, double meanSeconds, double medianSeconds) {}

    /** Count and mean cover all persisted successful samples. Median covers recent
     * in-memory successful samples only; NaN means no recent median is available. */
    public synchronized Optional<PhaseStatistics> statistics(Phase phase) {
        Objects.requireNonNull(phase);
        double[] seconds = snapshot(phase).stream()
                .filter(InSAR4SMExecutionMetrics::isSuccessfulSample)
                .mapToDouble(InSAR4SMExecutionMetrics::elapsedSeconds).sorted().toArray();
        int n = seconds.length;
        double median = n == 0 ? Double.NaN : n % 2 == 0
                ? (seconds[n/2-1] + seconds[n/2])/2 : seconds[n/2];
        return jdbc.query("""
                SELECT sample_count, total_seconds FROM execution_timing_statistics
                WHERE phase = ?
                """, (rs, row) -> new PhaseStatistics(rs.getLong("sample_count"),
                rs.getDouble("total_seconds") / rs.getLong("sample_count"), median),
                phase.name()).stream().findFirst();
    }
}
