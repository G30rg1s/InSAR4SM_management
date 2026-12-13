package InSAR4SMCore.InSAR4SMExecution.Communication;

import java.time.Duration;
import java.time.Instant;

public class InSAR4SMContainerResult {
    public enum ExecutionStatus { COMPLETED, FAILED, CANCELLED }

    public enum ExecutionOutcome {
        COMPLETED, FAILED, CANCELLED, NO_DATA,
        CREDENTIALS_REQUIRED, AUTHENTICATION_FAILED, NOT_IMPLEMENTED
    }

    private final String executionId;
    private final String containerId;
    private final String containerName;
    private final String imageReference;
    private final String imageId;
    private final String command;
    private final ExecutionStatus status;
    private final Long exitCode;
    private final Instant createdAt;
    private final Instant startedAt;
    private final Instant completedAt;
    private final String standardOutput;
    private final String standardError;
    private final String errorMessage;

    public InSAR4SMContainerResult(
            String executionId, String containerId, String containerName,
            String imageReference, String imageId, String command,
            ExecutionStatus status, Long exitCode, Instant createdAt,
            Instant startedAt, Instant completedAt, String standardOutput,
            String standardError, String errorMessage) {
        this.executionId = executionId;
        this.containerId = containerId;
        this.containerName = containerName;
        this.imageReference = imageReference;
        this.imageId = imageId;
        this.command = command;
        this.status = status;
        this.exitCode = exitCode;
        this.createdAt = createdAt;
        this.startedAt = startedAt;
        this.completedAt = completedAt;
        this.standardOutput = standardOutput == null ? "" : standardOutput;
        this.standardError = standardError == null ? "" : standardError;
        this.errorMessage = errorMessage;
    }

    public String getExecutionId() { return executionId; }
    public String getContainerId() { return containerId; }
    public String getContainerName() { return containerName; }
    public String getImageReference() { return imageReference; }
    public String getImageId() { return imageId; }
    public String getCommand() { return command; }
    public ExecutionStatus getStatus() { return status; }
    public Long getExitCode() { return exitCode; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getStartedAt() { return startedAt; }
    public Instant getCompletedAt() { return completedAt; }
    public String getStandardOutput() { return standardOutput; }
    public String getStandardError() { return standardError; }
    public String getErrorMessage() { return errorMessage; }

    /** Semantic CLI outcome, separate from the legacy container status. */
    public ExecutionOutcome getOutcome() {
        if (status == ExecutionStatus.CANCELLED || hasExitCode(130)) {
            return ExecutionOutcome.CANCELLED;
        }
        if (isSuccessful()) return ExecutionOutcome.COMPLETED;
        if (status != ExecutionStatus.FAILED) return ExecutionOutcome.FAILED;
        if (hasExitCode(2)) return ExecutionOutcome.NO_DATA;
        if (hasExitCode(3)) return ExecutionOutcome.CREDENTIALS_REQUIRED;
        if (hasExitCode(4)) return ExecutionOutcome.AUTHENTICATION_FAILED;
        if (hasExitCode(5)) return ExecutionOutcome.NOT_IMPLEMENTED;
        return ExecutionOutcome.FAILED;
    }

    private boolean hasExitCode(long expected) {
        return exitCode != null && exitCode == expected;
    }

    public boolean isSuccessful() {
        return status == ExecutionStatus.COMPLETED && hasExitCode(0);
    }

    /** Legacy container-level failure predicate, retained for compatibility. */
    public boolean isFailed() { return status == ExecutionStatus.FAILED; }
    public boolean isCancelled() { return getOutcome() == ExecutionOutcome.CANCELLED; }
    public boolean isNoData() { return getOutcome() == ExecutionOutcome.NO_DATA; }
    public boolean isCredentialsRequired() { return getOutcome() == ExecutionOutcome.CREDENTIALS_REQUIRED; }
    public boolean isAuthenticationFailed() { return getOutcome() == ExecutionOutcome.AUTHENTICATION_FAILED; }
    public boolean isNotImplemented() { return getOutcome() == ExecutionOutcome.NOT_IMPLEMENTED; }
    public boolean hasStandardOutput() { return !standardOutput.isBlank(); }
    public boolean hasStandardError() { return !standardError.isBlank(); }
    public boolean hasErrorMessage() { return errorMessage != null && !errorMessage.isBlank(); }

    public Long getExecutionDurationMs() {
        return startedAt == null || completedAt == null ? null :
                Duration.between(startedAt, completedAt).toMillis();
    }
    public Long getTotalDurationMs() {
        return createdAt == null || completedAt == null ? null :
                Duration.between(createdAt, completedAt).toMillis();
    }
    public Double getExecutionDurationSeconds() {
        Long ms = getExecutionDurationMs();
        return ms == null ? null : ms / 1000.0;
    }
    public Double getTotalDurationSeconds() {
        Long ms = getTotalDurationMs();
        return ms == null ? null : ms / 1000.0;
    }

    @Override
    public String toString() {
        return "InSAR4SMContainerResult{" +
                "executionId='" + executionId + '\'' +
                ", containerId='" + containerId + '\'' +
                ", containerName='" + containerName + '\'' +
                ", imageReference='" + imageReference + '\'' +
                ", imageId='" + imageId + '\'' +
                ", status=" + status +
                ", outcome=" + getOutcome() +
                ", exitCode=" + exitCode +
                ", createdAt=" + createdAt +
                ", startedAt=" + startedAt +
                ", completedAt=" + completedAt +
                ", executionDurationMs=" + getExecutionDurationMs() +
                '}';
    }
}
