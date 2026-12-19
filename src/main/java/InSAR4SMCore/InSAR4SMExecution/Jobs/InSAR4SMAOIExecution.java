package InSAR4SMCore.InSAR4SMExecution.Jobs;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

public record InSAR4SMAOIExecution(UUID jobId, long aoiId, String aoiCode,
        long sequenceNumber, InSAR4SMExecutionStatus status, Stage stage,
        LocalDate targetDate, Instant startedAt, Instant updatedAt, Instant completedAt,
        String message) {
    public enum Stage {
        QUEUED, AOI_PREPARATION, SOILGRIDS, AUTHENTICATION, DEM,
        ERA5, SAR, DRY_ACQUISITIONS, PROCESSING, VALIDATION, RESULTS, FINISHED,
        BATCH_PREPARATION, LOCAL_BATCH_REUSE, COVERAGE_CHECK,
        READY, WAITING_FOR_BATCH, PREDICTIVE_ACQUISITION
    }
}
