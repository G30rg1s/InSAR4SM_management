package InSAR4SMCore.InSAR4SMExecution.Authentication;

import InSAR4SMCore.InSAR4SMExecution.Communication
        .InSAR4SMContainerResult;

import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.Locale;
import java.util.UUID;

@RestController
@RequestMapping("/api/execution/authentication")
public class InSAR4SMAuthenticationController {

    private final InSAR4SMAuthenticationService authenticationService;

    public InSAR4SMAuthenticationController(
            InSAR4SMAuthenticationService authenticationService) {

        this.authenticationService = authenticationService;
    }

    @PostMapping("/sessions")
    public ResponseEntity<?> createSession(
            @RequestBody InSAR4SMCredentials credentials) {

        try {

            UUID sessionId =
                    authenticationService.createSession(credentials);

            return ResponseEntity
                    .status(HttpStatus.CREATED)
                    .cacheControl(CacheControl.noStore())
                    .body(Map.of(
                            "sessionId", sessionId,
                            "message", "Authentication session created.",
                            "status", authenticationService
                                    .getAuthenticationStatus(sessionId)
                    ));

        } catch (IllegalArgumentException exception) {

            return badRequest(exception.getMessage());

        } finally {

            if (credentials != null) {

                credentials.clear();
            }
        }
    }

    @PostMapping("/sessions/{sessionId}/authenticate")
    public ResponseEntity<?> authenticateSession(
            @PathVariable UUID sessionId,
            @RequestParam(required = false) String sensor) {

        if (!authenticationService.sessionExists(sessionId)) {

            return sessionNotFound();
        }

        String selectedSensor = sensor == null
                ? "NISAR" : sensor.trim().toUpperCase(Locale.ROOT);

        if (!selectedSensor.equals("NISAR")) {

            return badRequest("Only NISAR is supported.");
        }

        if (!authenticationService.hasCredentials(sessionId)) {

            return errorResponse(
                    HttpStatus.CONFLICT,
                    "Authentication credentials are required."
            );
        }

        try {

            InSAR4SMContainerResult result =
                    authenticationService.authenticateSession(
                            sessionId,
                            selectedSensor
                    );

            InSAR4SMAuthenticationStatus status =
                    authenticationService
                            .getAuthenticationStatus(sessionId);

            boolean authenticated =
                    result.isSuccessful()
                            && result.getImageId() != null
                            && authenticationService.isVerifiedFor(
                            sessionId, selectedSensor, result.getImageId());

            HttpStatus responseStatus;

            String message;

            if (authenticated) {

                responseStatus = HttpStatus.OK;

                message =
                        "Provider authentication completed successfully.";

            } else if (result.isCredentialsRequired()) {

                responseStatus = HttpStatus.UNPROCESSABLE_ENTITY;

                message =
                        status.getNasaMessage() + " " + status.getCopernicusMessage();

            } else if (result.isAuthenticationFailed()) {

                responseStatus = HttpStatus.BAD_GATEWAY;

                message =
                        "Provider verification failed. Check connectivity or provider availability and retry.";

            } else if (result.isCancelled()) {

                responseStatus = HttpStatus.CONFLICT;

                message =
                        "Authentication was cancelled.";

            } else {

                responseStatus = HttpStatus.SERVICE_UNAVAILABLE;

                message =
                        "Authentication could not be confirmed.";
            }

            return ResponseEntity
                    .status(responseStatus)
                    .cacheControl(CacheControl.noStore())
                    .body(Map.of(
                            "sessionId", sessionId,
                            "success", authenticated,
                            "message", message,
                            "outcome", result.getOutcome(),
                            "sensor", selectedSensor,
                            "credentialsRejected", result.isCredentialsRequired(),
                            "verified", authenticated,
                            "status", status
                    ));

        } catch (IllegalArgumentException exception) {

            return badRequest(
                    "Invalid authentication request."
            );

        } catch (IllegalStateException exception) {

            if (!authenticationService.sessionExists(sessionId)) {

                return sessionNotFound();
            }

            return errorResponse(
                    HttpStatus.CONFLICT,
                    "Authentication cannot be started in the current state."
            );

        } catch (RuntimeException exception) {

            return errorResponse(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "Authentication service is temporarily unavailable."
            );
        }
    }

    @GetMapping("/sessions/{sessionId}/status")
    public ResponseEntity<?> getAuthenticationStatus(
            @PathVariable UUID sessionId) {

        if (!authenticationService.sessionExists(sessionId)) {

            return sessionNotFound();
        }

        try {

            InSAR4SMAuthenticationStatus status =
                    authenticationService
                            .getAuthenticationStatus(sessionId);

            return ResponseEntity.ok()
                    .cacheControl(CacheControl.noStore())
                    .body(status);

        } catch (IllegalStateException exception) {

            return sessionNotFound();
        }
    }

    @PutMapping("/sessions/{sessionId}/credentials")
    public ResponseEntity<?> updateCredentials(
            @PathVariable UUID sessionId,
            @RequestBody InSAR4SMCredentials credentials) {

        try {

            if (!authenticationService.sessionExists(sessionId)) {

                return sessionNotFound();
            }

            authenticationService.updateCredentials(
                    sessionId,
                    credentials
            );

            return ResponseEntity.ok()
                    .cacheControl(CacheControl.noStore())
                    .body(Map.of(
                            "sessionId", sessionId,
                            "message", "Credentials updated. Provider verification is required.",
                            "status", authenticationService
                                    .getAuthenticationStatus(sessionId)
                    ));

        } catch (IllegalArgumentException exception) {

            return badRequest(exception.getMessage());

        } catch (IllegalStateException exception) {

            if (!authenticationService.sessionExists(sessionId)) {

                return sessionNotFound();
            }

            return errorResponse(
                    HttpStatus.CONFLICT,
                    "Credentials cannot be updated in the current state."
            );

        } finally {

            if (credentials != null) {

                credentials.clear();
            }
        }
    }

    @GetMapping("/sessions/{sessionId}/credentials/available")
    public ResponseEntity<?> hasCredentials(
            @PathVariable UUID sessionId) {

        if (!authenticationService.sessionExists(sessionId)) {

            return sessionNotFound();
        }

        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(Map.of(
                        "sessionId", sessionId,
                        "credentialsAvailable",
                        authenticationService.hasCredentials(sessionId)
                ));
    }

    @DeleteMapping("/sessions/{sessionId}")
    public ResponseEntity<?> closeSession(
            @PathVariable UUID sessionId) {

        if (!authenticationService.sessionExists(sessionId)) {

            return sessionNotFound();
        }

        authenticationService.closeSession(sessionId);

        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(Map.of(
                        "sessionId", sessionId,
                        "success", true,
                        "message", "Authentication session closed."
                ));
    }

    @GetMapping("/configuration")
    public ResponseEntity<?> getAuthenticationConfiguration() {

        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(Map.ofEntries(

                        Map.entry(
                                "automaticReauthentication", true
                        ),

                        Map.entry(
                                "maxReauthenticationAttempts",
                                authenticationService
                                        .getMaxReauthenticationAttempts()
                        ),

                        Map.entry(
                                "retryDelayMs",
                                authenticationService.getRetryDelayMs()
                        ),

                        Map.entry(
                                "nasaAuthenticationType",
                                "USERNAME_PASSWORD"
                        ),

                        Map.entry(
                                "copernicusAuthenticationType",
                                "API_TOKEN"
                        ),

                        Map.entry(
                                "credentialsStorage",
                                "IN_MEMORY"
                        ),

                        Map.entry(
                                "credentialsPersisted",
                                false
                        ),

                        Map.entry(
                                "credentialsRequiredAfterRestart",
                                true
                        ),

                        Map.entry(
                                "manualAuthenticationSupported",
                                true
                        ),

                        Map.entry(
                                "credentialUpdatesSupported",
                                true
                        ),

                        Map.entry(
                                "supportedSensors",
                                java.util.List.of("NISAR")
                        )
                ));
    }

    private ResponseEntity<?> badRequest(String message) {

        return errorResponse(
                HttpStatus.BAD_REQUEST,
                message
        );
    }

    private ResponseEntity<?> sessionNotFound() {

        return errorResponse(
                HttpStatus.NOT_FOUND,
                "Authentication session not found."
        );
    }

    private ResponseEntity<?> errorResponse(
            HttpStatus status,
            String message) {

        return ResponseEntity
                .status(status)
                .cacheControl(CacheControl.noStore())
                .body(Map.of(
                        "success", false,
                        "message", message
                ));
    }
}
