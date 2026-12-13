package InSAR4SMCore.InSAR4SMExecution.Authentication;

import java.time.Instant;

public class InSAR4SMAuthenticationStatus {

    public enum Status {
        NOT_AUTHENTICATED,
        AUTHENTICATING,
        AUTHENTICATED,
        EXPIRED,
        REAUTHENTICATING,
        FAILED,
        CREDENTIALS_REQUIRED
    }

    private Status nasaStatus = Status.NOT_AUTHENTICATED;
    private Status copernicusStatus = Status.NOT_AUTHENTICATED;

    private String nasaMessage = "NASA authentication not initialized.";
    private String copernicusMessage = "Copernicus authentication not initialized.";

    private Instant nasaLastAuthentication;
    private Instant copernicusLastAuthentication;

    private Instant nasaLastStatusUpdate = Instant.now();
    private Instant copernicusLastStatusUpdate = Instant.now();

    private int nasaRetryAttempts;
    private int copernicusRetryAttempts;

    public InSAR4SMAuthenticationStatus() {
    }

    public synchronized Status getNasaStatus() {
        return nasaStatus;
    }

    public synchronized Status getCopernicusStatus() {
        return copernicusStatus;
    }

    public synchronized String getNasaMessage() {
        return nasaMessage;
    }

    public synchronized String getCopernicusMessage() {
        return copernicusMessage;
    }

    public synchronized Instant getNasaLastAuthentication() {
        return nasaLastAuthentication;
    }

    public synchronized Instant getCopernicusLastAuthentication() {
        return copernicusLastAuthentication;
    }

    public synchronized Instant getNasaLastStatusUpdate() {
        return nasaLastStatusUpdate;
    }

    public synchronized Instant getCopernicusLastStatusUpdate() {
        return copernicusLastStatusUpdate;
    }

    public synchronized int getNasaRetryAttempts() {
        return nasaRetryAttempts;
    }

    public synchronized int getCopernicusRetryAttempts() {
        return copernicusRetryAttempts;
    }

    public synchronized boolean isNasaAuthenticated() {
        return nasaStatus == Status.AUTHENTICATED;
    }

    public synchronized boolean isCopernicusAuthenticated() {
        return copernicusStatus == Status.AUTHENTICATED;
    }

    public synchronized boolean isFullyAuthenticated() {
        return isNasaAuthenticated()
                && isCopernicusAuthenticated();
    }

    public synchronized boolean isReauthenticating() {
        return nasaStatus == Status.REAUTHENTICATING
                || copernicusStatus == Status.REAUTHENTICATING;
    }

    public synchronized boolean isCredentialsRequired() {
        return nasaStatus == Status.CREDENTIALS_REQUIRED
                || copernicusStatus == Status.CREDENTIALS_REQUIRED;
    }

    public synchronized void updateNasaStatus(
            Status status,
            String message) {

        if (status == null) {
            throw new IllegalArgumentException(
                    "NASA authentication status cannot be null."
            );
        }

        nasaStatus = status;
        nasaMessage = message;
        nasaLastStatusUpdate = Instant.now();

        if (status == Status.AUTHENTICATED) {
            nasaLastAuthentication = nasaLastStatusUpdate;
            nasaRetryAttempts = 0;
        }
    }

    public synchronized void updateCopernicusStatus(
            Status status,
            String message) {

        if (status == null) {
            throw new IllegalArgumentException(
                    "Copernicus authentication status cannot be null."
            );
        }

        copernicusStatus = status;
        copernicusMessage = message;
        copernicusLastStatusUpdate = Instant.now();

        if (status == Status.AUTHENTICATED) {
            copernicusLastAuthentication = copernicusLastStatusUpdate;
            copernicusRetryAttempts = 0;
        }
    }

    public synchronized void incrementNasaRetryAttempts() {
        nasaRetryAttempts++;
    }

    public synchronized void incrementCopernicusRetryAttempts() {
        copernicusRetryAttempts++;
    }

    public synchronized void reset() {

        nasaStatus = Status.NOT_AUTHENTICATED;
        copernicusStatus = Status.NOT_AUTHENTICATED;

        nasaMessage = "NASA authentication not initialized.";
        copernicusMessage = "Copernicus authentication not initialized.";

        nasaLastAuthentication = null;
        copernicusLastAuthentication = null;

        Instant now = Instant.now();

        nasaLastStatusUpdate = now;
        copernicusLastStatusUpdate = now;

        nasaRetryAttempts = 0;
        copernicusRetryAttempts = 0;
    }
}