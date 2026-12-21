package InSAR4SMCore.InSAR4SMExecution.Jobs;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

public record InSAR4SMAOIExecution(UUID jobId, long aoiId, String aoiCode,
        long sequenceNumber, InSAR4SMExecutionStatus status, Stage stage,
        LocalDate targetDate, Instant startedAt, Instant updatedAt, Instant completedAt,
        String message, Integer batchNumber) {

    public InSAR4SMAOIExecution {
        // Null means that an AOI has not yet been assigned to a batch.
        if (batchNumber != null && batchNumber < 1) {
            throw new IllegalArgumentException("Batch number must be positive.");
        }
    }

    /** Preserve existing callers that create records without a batch assignment. */
    public InSAR4SMAOIExecution(UUID jobId, long aoiId, String aoiCode,
            long sequenceNumber, InSAR4SMExecutionStatus status, Stage stage,
            LocalDate targetDate, Instant startedAt, Instant updatedAt,
            Instant completedAt, String message) {
        this(jobId, aoiId, aoiCode, sequenceNumber, status, stage, targetDate,
                startedAt, updatedAt, completedAt, message, null);
    }

    public enum Stage {
        QUEUED, AOI_PREPARATION, SOILGRIDS, AUTHENTICATION, DEM,
        ERA5, SAR, DRY_ACQUISITIONS, PROCESSING, VALIDATION, RESULTS, FINISHED,
        BATCH_PREPARATION, LOCAL_BATCH_REUSE, COVERAGE_CHECK,
        READY, WAITING_FOR_BATCH, PREDICTIVE_ACQUISITION
    }
}
