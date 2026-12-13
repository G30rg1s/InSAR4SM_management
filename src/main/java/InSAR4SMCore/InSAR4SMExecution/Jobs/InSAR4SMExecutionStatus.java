package InSAR4SMCore.InSAR4SMExecution.Jobs;

public enum InSAR4SMExecutionStatus {
    QUEUED, RUNNING, PAUSE_REQUESTED, PAUSED, CREDENTIALS_REQUIRED,
    CANCEL_REQUESTED, CANCELLED, COMPLETED, PARTIALLY_COMPLETED,
    INSUFFICIENT_DATA, FAILED, INTERRUPTED;

    public boolean isTerminal() {
        return switch (this) {
            case CANCELLED, COMPLETED, PARTIALLY_COMPLETED, INSUFFICIENT_DATA, FAILED -> true;
            default -> false;
        };
    }
}
