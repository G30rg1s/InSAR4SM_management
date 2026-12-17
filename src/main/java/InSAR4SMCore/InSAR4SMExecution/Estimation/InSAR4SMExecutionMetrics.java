package InSAR4SMCore.InSAR4SMExecution.Estimation;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** Immutable timing observation; acquisition and AOI work may overlap. */
public record InSAR4SMExecutionMetrics(
        UUID jobId,
        UUID batchId,
        Long aoiId,
        Phase phase,
        Instant startedAt,
        Instant finishedAt,
        long elapsedNanos,
        Outcome outcome) {

    public enum Phase {
        BATCH_ACQUISITION,
        AOI_PREPARATION,
        COVERAGE_CHECK,
        DRY_ACQUISITIONS,
        PROCESSING,
        RESULT_COMMIT,
        BATCH_CLEANUP,
        AOI_TOTAL
    }

    public enum Outcome {
        COMPLETED, FAILED, CANCELLED, INSUFFICIENT_DATA, CREDENTIALS_REQUIRED
    }

    public InSAR4SMExecutionMetrics {
        Objects.requireNonNull(jobId, "Job ID is required.");
        Objects.requireNonNull(batchId, "Batch ID is required.");
        Objects.requireNonNull(phase, "Phase is required.");
        Objects.requireNonNull(startedAt, "Start timestamp is required.");
        Objects.requireNonNull(finishedAt, "Finish timestamp is required.");
        Objects.requireNonNull(outcome, "Outcome is required.");
        if (elapsedNanos < 0 || (aoiId != null && aoiId <= 0)) {
            throw new IllegalArgumentException("Invalid execution metrics.");
        }
        boolean batchPhase = phase == Phase.BATCH_ACQUISITION
                || phase == Phase.BATCH_CLEANUP;
        if (batchPhase != (aoiId == null)) {
            throw new IllegalArgumentException("Metric scope does not match phase.");
        }
    }

    /** Use monotonic elapsed time, not wall-clock differences. */
    public Duration duration() {
        return Duration.ofNanos(elapsedNanos);
    }

    public double elapsedSeconds() {
        return elapsedNanos / 1_000_000_000.0;
    }

    public boolean isSuccessfulSample() {
        return outcome == Outcome.COMPLETED && elapsedNanos > 0;
    }
}
