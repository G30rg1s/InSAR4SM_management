package InSAR4SMCore.InSAR4SMExecution.Jobs;

import InSAR4SMCore.InSAR4SMExecution.Configuration.InSAR4SMExecutionConfiguration;
import InSAR4SMCore.InSAR4SMExecution.Configuration.InSAR4SMExecutionRequest.ExecutionScope;
import java.time.Instant;
import java.time.Duration;
import java.util.UUID;

public record InSAR4SMExecutionJob(
        UUID id, ExecutionScope scope, InSAR4SMExecutionConfiguration configuration,
        String imageId, InSAR4SMExecutionStatus status, long totalAois,
        long completedAois, long failedAois, long insufficientAois, long cancelledAois,
        Instant createdAt, Instant startedAt, Instant updatedAt, Instant completedAt,
        String message) {
    public InSAR4SMExecutionJob { configuration = configuration.copy(); }
    @Override public InSAR4SMExecutionConfiguration configuration() { return configuration.copy(); }
    public String getJobName() {
        return configuration.getJobName();
    }

    public boolean isRerunnable() {
        return scope == ExecutionScope.SELECTED_AOIS && totalAois > 0 && status.isTerminal();
    }

    public long processedAois() { return completedAois + failedAois + insufficientAois + cancelledAois; }
    public double progressPercent() { return totalAois == 0 ? 0 : 100.0 * processedAois() / totalAois; }
    public Long durationMs() { return startedAt == null ? null : Duration.between(startedAt, completedAt == null ? Instant.now() : completedAt).toMillis(); }
}
