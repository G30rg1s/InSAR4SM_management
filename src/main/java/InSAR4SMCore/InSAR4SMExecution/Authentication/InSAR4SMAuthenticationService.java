package InSAR4SMCore.InSAR4SMExecution.Authentication;

import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMContainerService;
import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMContainerResult;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Consumer;

import static InSAR4SMCore.InSAR4SMExecution.Authentication
        .InSAR4SMAuthenticationStatus.Status;

@Service
public class InSAR4SMAuthenticationService {

    private static final int MAX_REAUTHENTICATION_ATTEMPTS = 3;

    private static final long RETRY_DELAY_MS = 5000L;

    private static final String SENSOR = "NISAR";

    private static final String EVENT_PREFIX = "INSAR4SM_EVENT ";

    private static final ObjectMapper JSON = new ObjectMapper();

    private final InSAR4SMContainerService containerService;

    private final ConcurrentMap<UUID, AuthenticationSession> sessions =
            new ConcurrentHashMap<>();

    private static class AuthenticationSession {

        private InSAR4SMCredentials credentials;

        private final InSAR4SMAuthenticationStatus status =
                new InSAR4SMAuthenticationStatus();

        private boolean authenticationInProgress;

        private boolean closed;

        private long revision;

        private String verifiedSensor;
        private String verifiedImageId;

        private AuthenticationSession(InSAR4SMCredentials credentials) {
            this.credentials = credentials;
        }
    }

    public InSAR4SMAuthenticationService(
            InSAR4SMContainerService containerService) {

        this.containerService = containerService;
    }

    public UUID createSession(InSAR4SMCredentials credentials) {

        validateCredentials(credentials);

        UUID sessionId = UUID.randomUUID();

        sessions.put(
                sessionId,
                new AuthenticationSession(copyCredentials(credentials))
        );

        return sessionId;
    }

    public void updateCredentials(
            UUID sessionId,
            InSAR4SMCredentials credentials) {

        validateCredentials(credentials);

        AuthenticationSession session = requireSession(sessionId);

        synchronized (session) {

            ensureOpen(session);

            if (session.authenticationInProgress) {
                throw new IllegalStateException("Authentication is in progress.");
            }
            session.verifiedSensor = null;
            session.verifiedImageId = null;
            session.credentials.clear();

            session.credentials = copyCredentials(credentials);

            session.revision++;

            session.status.reset();
        }
    }

    public InSAR4SMCredentials getCredentials(UUID sessionId) {

        AuthenticationSession session = requireSession(sessionId);

        synchronized (session) {

            ensureOpen(session);

            return copyCredentials(session.credentials);
        }
    }

    public InSAR4SMAuthenticationStatus getAuthenticationStatus(
            UUID sessionId) {

        return requireSession(sessionId).status;
    }

    public boolean hasCredentials(UUID sessionId) {

        if (sessionId == null) {
            return false;
        }

        AuthenticationSession session = sessions.get(sessionId);

        if (session == null) {
            return false;
        }

        synchronized (session) {

            return !session.closed
                    && session.credentials.isComplete();
        }
    }

    public boolean isFullyAuthenticated(UUID sessionId) {

        AuthenticationSession session = requireSession(sessionId);
        synchronized (session) {
            ensureOpen(session);
            return !session.authenticationInProgress
                    && session.status.isFullyAuthenticated();
        }
    }

    public boolean isVerifiedFor(UUID sessionId, String sensor, String imageId) {
        AuthenticationSession session = requireSession(sessionId);
        synchronized (session) {
            ensureOpen(session);
            return !session.authenticationInProgress
                    && session.credentials.isComplete()
                    && session.status.isFullyAuthenticated()
                    && SENSOR.equals(sensor) && SENSOR.equals(session.verifiedSensor)
                    && imageId != null && imageId.equals(session.verifiedImageId);
        }
    }

    public void verifyBeforeExecution(UUID sessionId, String sensor, String imageId) {
        if (!SENSOR.equals(sensor) || imageId == null || imageId.isBlank()) {
            throw new IllegalArgumentException("Sensor and pinned image are required.");
        }
        authenticateSession(sessionId, sensor, imageId, line -> {});
        if (!isVerifiedFor(sessionId, sensor, imageId)) {
            InSAR4SMAuthenticationStatus status = getAuthenticationStatus(sessionId);
            throw new IllegalStateException(status.getNasaMessage()
                    + " " + status.getCopernicusMessage());
        }
    }

    public InSAR4SMContainerResult authenticateSession(
            UUID sessionId,
            String sensor,
            String pinnedImageId,
            Consumer<String> eventConsumer) {

        if (sensor != null && !SENSOR.equals(sensor)) {

            throw new IllegalArgumentException(
                    "Unsupported satellite sensor."
            );
        }

        AuthenticationSession session = requireSession(sessionId);

        InSAR4SMCredentials credentials;

        long revision;

        synchronized (session) {

            ensureOpen(session);

            if (session.authenticationInProgress) {

                throw new IllegalStateException(
                        "Authentication is already in progress."
                );
            }

            validateCredentials(session.credentials);

            credentials = copyCredentials(session.credentials);

            revision = session.revision;

            session.verifiedSensor = null;
            session.verifiedImageId = null;
            session.authenticationInProgress = true;

            startAuthentication(sessionId);
        }

        List<String> arguments = List.of("authenticate", "--sensor", SENSOR);

        String executionId =
                "auth-" + UUID.randomUUID();

        try {

            InSAR4SMContainerResult result =
                    containerService.executeAuthenticated(
                            executionId,
                            arguments,
                            pinnedImageId,
                            eventConsumer != null
                                    ? eventConsumer
                                    : line -> {},
                            credentials.getNasaUsername(),
                            credentials.getNasaPassword(),
                            credentials.getCopernicusApiToken()
                    );

            synchronized (session) {

                if (!session.closed
                        && session.revision == revision) {

                    applyAuthenticationResult(session, result);
                    if (session.status.isFullyAuthenticated()
                            && result.getImageId() != null
                            && (pinnedImageId == null || pinnedImageId.equals(result.getImageId()))) {
                        session.verifiedSensor = SENSOR;
                        session.verifiedImageId = result.getImageId();
                    } else if (session.status.isFullyAuthenticated()) {
                        setBothFailed(session, "Authentication image could not be verified.");
                    }
                }
            }

            return result;

        } catch (RuntimeException exception) {

            synchronized (session) {

                if (!session.closed
                        && session.revision == revision) {

                    setBothFailed(
                            session,
                            "Authentication execution failed."
                    );
                }
            }

            throw exception;

        } finally {

            credentials.clear();

            synchronized (session) {

                session.authenticationInProgress = false;
            }
        }
    }

    public InSAR4SMContainerResult authenticateSession(
            UUID sessionId,
            String sensor) {

        return authenticateSession(
                sessionId,
                sensor,
                null,
                line -> {}
        );
    }

    private void applyAuthenticationResult(
            AuthenticationSession session,
            InSAR4SMContainerResult result) {

        JsonNode terminalEvent = findTerminalEvent(
                result.getStandardOutput(),
                "authenticate"
        );

        if (result.isCancelled()) {
            session.status.reset();
            return;
        }
        if (terminalEvent != null
                && terminalEvent.path("nasaAuthenticated").isBoolean()
                && terminalEvent.path("copernicusAuthenticated").isBoolean()) {
            boolean nasa = terminalEvent.path("nasaAuthenticated").booleanValue();
            boolean cds = terminalEvent.path("copernicusAuthenticated").booleanValue();
            if (nasa && cds && (!result.isSuccessful()
                    || !"COMPLETED".equals(terminalEvent.path("status").asText()))) {
                session.status.reset();
                return;
            }
            applyProviderResult(session, terminalEvent, true, nasa);
            applyProviderResult(session, terminalEvent, false, cds);
            return;
        }
        session.status.reset();
        if (result.isCredentialsRequired()) {
            applyCredentialsRequired(session, terminalEvent == null ? "UNKNOWN"
                    : terminalEvent.path("provider").asText("UNKNOWN"));
        }
        org.slf4j.LoggerFactory.getLogger(InSAR4SMAuthenticationService.class)
                .warn("Authentication ended without independent provider results: {}", result.getOutcome());
    }

    private void applyProviderResult(AuthenticationSession session, JsonNode event,
                                     boolean nasa, boolean authenticated) {
        String key = nasa ? "nasa" : "copernicus";
        String name = nasa ? "NASA Earthdata" : "Copernicus CDS";
        String reason = event.path(key + "Reason").asText("UNCONFIRMED");
        String detail = switch (reason) {
            case "VERIFIED" -> authenticated ? "verified" : "not confirmed";
            case "REJECTED" -> "credentials rejected";
            case "FORBIDDEN" -> "access forbidden";
            case "RATE_LIMITED" -> "rate limited";
            case "PROVIDER_UNAVAILABLE" -> "provider unavailable";
            case "CLIENT_ERROR" -> "client library error";
            case "TLS_ERROR" -> "TLS error";
            case "TIMEOUT" -> "connection timeout";
            case "CONNECTION_ERROR" -> "connection error";
            default -> "verification not confirmed";
        };
        int http = event.path(key + "HttpStatus").asInt(-1);
        String message = name + ": " + detail + (http >= 100 && http <= 599 ? " (HTTP " + http + ")" : "") + ".";
        Status status = authenticated ? Status.AUTHENTICATED
                : "REJECTED".equals(reason) ? Status.CREDENTIALS_REQUIRED : Status.FAILED;
        if (nasa) session.status.updateNasaStatus(status, message);
        else session.status.updateCopernicusStatus(status, message);
        org.slf4j.LoggerFactory.getLogger(InSAR4SMAuthenticationService.class)
                .info("Authentication: {}", message);
    }

    private JsonNode findTerminalEvent(
            String output,
            String stage) {

        JsonNode terminalEvent = null;

        if (output == null || output.isBlank()) {

            return null;
        }

        for (String line : output.split("\\R")) {

            if (!line.startsWith(EVENT_PREFIX)) {

                continue;
            }

            try {

                JsonNode event = JSON.readTree(
                        line.substring(EVENT_PREFIX.length())
                );

                if (event == null || !event.isObject()) {

                    continue;
                }

                if (!stage.equals(
                        event.path("stage").asText()
                )) {

                    continue;
                }

                String status = event.path("status").asText();

                if ("COMPLETED".equals(status)
                        || "FAILED".equals(status)
                        || "CREDENTIALS_REQUIRED".equals(status)
                        || "AUTHENTICATION_FAILED".equals(status)
                        || "CANCELLED".equals(status)) {

                    terminalEvent = event;
                }

            } catch (Exception ignored) {

            }
        }

        return terminalEvent;
    }

    private void applyCredentialsRequired(
            AuthenticationSession session,
            String provider) {

        session.status.reset();

        switch (provider) {

            case "NASA" ->

                    session.status.updateNasaStatus(
                            Status.CREDENTIALS_REQUIRED,
                            "Please provide valid NASA Earthdata credentials."
                    );

            case "COPERNICUS", "CDS" ->

                    session.status.updateCopernicusStatus(
                            Status.CREDENTIALS_REQUIRED,
                            "Please provide a valid Copernicus CDS API token."
                    );

            default -> {

                session.status.updateNasaStatus(
                        Status.CREDENTIALS_REQUIRED,
                        "Provider credentials must be verified."
                );

                session.status.updateCopernicusStatus(
                        Status.CREDENTIALS_REQUIRED,
                        "Provider credentials must be verified."
                );
            }
        }
    }

    private void setBothFailed(
            AuthenticationSession session,
            String message) {

        session.status.updateNasaStatus(
                Status.FAILED,
                message
        );

        session.status.updateCopernicusStatus(
                Status.FAILED,
                message
        );
    }

    public void startAuthentication(UUID sessionId) {

        AuthenticationSession session = requireSession(sessionId);

        synchronized (session) {

            ensureOpen(session);

            session.verifiedSensor = null;
            session.verifiedImageId = null;

            session.status.updateNasaStatus(
                    Status.AUTHENTICATING,
                    "Authenticating with NASA Earthdata."
            );

            session.status.updateCopernicusStatus(
                    Status.AUTHENTICATING,
                    "Authenticating with Copernicus CDS."
            );
        }
    }

    public void markNasaAuthenticated(UUID sessionId) {

        updateProviderStatus(
                sessionId,
                true,
                Status.AUTHENTICATED,
                "NASA Earthdata authentication successful."
        );
    }

    public void markCopernicusAuthenticated(UUID sessionId) {

        updateProviderStatus(
                sessionId,
                false,
                Status.AUTHENTICATED,
                "Copernicus CDS authentication successful."
        );
    }

    public void markNasaExpired(UUID sessionId) {

        updateProviderStatus(
                sessionId,
                true,
                Status.EXPIRED,
                "NASA Earthdata authentication expired."
        );
    }

    public void markCopernicusExpired(UUID sessionId) {

        updateProviderStatus(
                sessionId,
                false,
                Status.EXPIRED,
                "Copernicus authentication expired."
        );
    }

    public boolean requestNasaReauthentication(UUID sessionId) {

        AuthenticationSession session = requireSession(sessionId);

        synchronized (session) {

            ensureOpen(session);

            if (!session.credentials.hasNasaCredentials()) {

                markNasaCredentialsRequired(sessionId);

                return false;
            }

            if (session.status.getNasaRetryAttempts()
                    >= MAX_REAUTHENTICATION_ATTEMPTS) {

                markNasaAuthenticationFailed(sessionId);

                return false;
            }

            session.verifiedSensor = null;
            session.verifiedImageId = null;
            session.status.incrementNasaRetryAttempts();

            session.status.updateNasaStatus(
                    Status.REAUTHENTICATING,
                    "Re-authenticating with NASA Earthdata."
            );

            return true;
        }
    }

    public boolean requestCopernicusReauthentication(UUID sessionId) {

        AuthenticationSession session = requireSession(sessionId);

        synchronized (session) {

            ensureOpen(session);

            if (!session.credentials.hasCopernicusCredentials()) {

                markCopernicusCredentialsRequired(sessionId);

                return false;
            }

            if (session.status.getCopernicusRetryAttempts()
                    >= MAX_REAUTHENTICATION_ATTEMPTS) {

                markCopernicusAuthenticationFailed(sessionId);

                return false;
            }

            session.verifiedSensor = null;
            session.verifiedImageId = null;
            session.status.incrementCopernicusRetryAttempts();

            session.status.updateCopernicusStatus(
                    Status.REAUTHENTICATING,
                    "Re-authenticating with Copernicus CDS."
            );

            return true;
        }
    }

    public void markNasaAuthenticationFailed(UUID sessionId) {

        updateProviderStatus(
                sessionId,
                true,
                Status.FAILED,
                "NASA Earthdata authentication failed."
        );
    }

    public void markCopernicusAuthenticationFailed(UUID sessionId) {

        updateProviderStatus(
                sessionId,
                false,
                Status.FAILED,
                "Copernicus CDS authentication failed."
        );
    }

    public void markNasaCredentialsRequired(UUID sessionId) {

        updateProviderStatus(
                sessionId,
                true,
                Status.CREDENTIALS_REQUIRED,
                "Please provide valid NASA Earthdata credentials."
        );
    }

    public void markCopernicusCredentialsRequired(UUID sessionId) {

        updateProviderStatus(
                sessionId,
                false,
                Status.CREDENTIALS_REQUIRED,
                "Please provide a valid Copernicus CDS API token."
        );
    }

    private void updateProviderStatus(
            UUID sessionId,
            boolean nasa,
            Status status,
            String message) {

        AuthenticationSession session = requireSession(sessionId);

        synchronized (session) {

            ensureOpen(session);
            if (status != Status.AUTHENTICATED) {
                session.verifiedSensor = null;
                session.verifiedImageId = null;
            }

            if (nasa) {

                session.status.updateNasaStatus(
                        status,
                        message
                );

            } else {

                session.status.updateCopernicusStatus(
                        status,
                        message
                );
            }
        }
    }

    public int getMaxReauthenticationAttempts() {

        return MAX_REAUTHENTICATION_ATTEMPTS;
    }

    public long getRetryDelayMs() {

        return RETRY_DELAY_MS;
    }

    public boolean sessionExists(UUID sessionId) {

        return sessionId != null
                && sessions.containsKey(sessionId);
    }

    public void closeSession(UUID sessionId) {

        if (sessionId == null) {

            return;
        }

        AuthenticationSession session =
                sessions.remove(sessionId);

        if (session != null) {

            synchronized (session) {

                session.closed = true;
                session.verifiedSensor = null;
                session.verifiedImageId = null;

                session.revision++;

                session.credentials.clear();

                session.status.reset();
            }
        }
    }

    private AuthenticationSession requireSession(UUID sessionId) {

        if (sessionId == null) {

            throw new IllegalArgumentException(
                    "Authentication session ID is required."
            );
        }

        AuthenticationSession session = sessions.get(sessionId);

        if (session == null) {

            throw new IllegalStateException(
                    "Authentication session does not exist."
            );
        }

        return session;
    }

    private void ensureOpen(AuthenticationSession session) {

        if (session.closed) {

            throw new IllegalStateException(
                    "Authentication session is closed."
            );
        }
    }

    private void validateCredentials(
            InSAR4SMCredentials credentials) {

        if (credentials == null) {

            throw new IllegalArgumentException(
                    "Authentication credentials are required."
            );
        }

        if (!credentials.hasNasaCredentials()) {

            throw new IllegalArgumentException(
                    "NASA Earthdata username and password are required."
            );
        }

        if (!credentials.hasCopernicusCredentials()) {

            throw new IllegalArgumentException(
                    "Copernicus CDS API token is required."
            );
        }
    }

    private InSAR4SMCredentials copyCredentials(
            InSAR4SMCredentials credentials) {

        return new InSAR4SMCredentials(
                credentials.getNasaUsername(),
                credentials.getNasaPassword(),
                credentials.getCopernicusApiToken()
        );
    }
}
