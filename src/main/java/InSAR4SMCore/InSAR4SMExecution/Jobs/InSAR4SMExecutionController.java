package InSAR4SMCore.InSAR4SMExecution.Jobs;

import InSAR4SMCore.InSAR4SMExecution.Configuration
        .InSAR4SMExecutionRequest;

import org.springframework.http.*;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.bind.annotation.*;

import java.util.*;

@RestController
@RequestMapping("/api/execution/jobs")
public class InSAR4SMExecutionController {

    private final InSAR4SMExecutionService service;

    public InSAR4SMExecutionController(
            InSAR4SMExecutionService service) {

        this.service = service;
    }

    /** Null or false keeps the original pinned image on normal resume. */
    public record ResumeRequest(
            UUID authenticationSessionId,
            Boolean useLatestImage) {

        public ResumeRequest(UUID authenticationSessionId) {
            this(authenticationSessionId, null);
        }
    }

    /** Null or true selects the current image for a failed-AOI retry. */
    public record RetryRequest(
            UUID authenticationSessionId,
            Boolean useLatestImage) {
    }

    private static <T> ResponseEntity<T> response(
            T body,
            HttpStatus status) {

        return ResponseEntity
                .status(status)
                .cacheControl(CacheControl.noStore())
                .body(body);
    }

    @GetMapping("/availability")
    public ResponseEntity<?> availability() {

        return response(
                service.availability(),
                HttpStatus.OK
        );
    }

    @PostMapping
    public ResponseEntity<?> start(
            @RequestBody InSAR4SMExecutionRequest request) {

        return response(
                service.start(request),
                HttpStatus.ACCEPTED
        );
    }

    @GetMapping
    public ResponseEntity<?> list(
            @RequestParam(defaultValue = "25")
            int limit) {

        return response(
                service.list(limit),
                HttpStatus.OK
        );
    }

    @GetMapping("/{id}")
    public ResponseEntity<?> get(
            @PathVariable UUID id) {

        return response(
                service.get(id),
                HttpStatus.OK
        );
    }

    @GetMapping("/{id}/aois")
    public ResponseEntity<?> aois(
            @PathVariable UUID id,

            @RequestParam(defaultValue = "0")
            long after,

            @RequestParam(defaultValue = "100")
            int limit) {

        return response(
                service.aois(id, after, limit),
                HttpStatus.OK
        );
    }

    @GetMapping("/{id}/running-aoi")
    public ResponseEntity<?> runningAoi(@PathVariable UUID id) {
        var running = service.runningAoi(id);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("jobId", id);
        body.put("runningAoiAvailable", running.isPresent());
        body.put("runningAoi", running.orElse(null));
        return response(body, HttpStatus.OK);
    }

    @GetMapping("/{id}/aois/{aoiId}/history")
    public ResponseEntity<?> history(
            @PathVariable UUID id,

            @PathVariable long aoiId,

            @RequestParam(defaultValue = "0")
            long after,

            @RequestParam(defaultValue = "100")
            int limit) {

        return response(
                service.history(
                        id,
                        aoiId,
                        after,
                        limit
                ),
                HttpStatus.OK
        );
    }

    @GetMapping("/{id}/aois/{aoiId}/progress")
    public ResponseEntity<?> currentProgress(
            @PathVariable UUID id,
            @PathVariable long aoiId) {

        var progress = service.currentProgress(
                id,
                aoiId
        );

        Map<String, Object> body =
                new LinkedHashMap<>();

        body.put("jobId", id);

        body.put("aoiId", aoiId);

        body.put(
                "progressAvailable",
                progress.isPresent()
        );

        body.put(
                "progress",
                progress.orElse(null)
        );

        return response(
                body,
                HttpStatus.OK
        );
    }

    @GetMapping("/{id}/aois/{aoiId}/progress/history")
    public ResponseEntity<?> progressHistory(
            @PathVariable UUID id,

            @PathVariable long aoiId,

            @RequestParam(defaultValue = "0")
            long after,

            @RequestParam(defaultValue = "100")
            int limit) {

        return response(
                service.progressHistory(
                        id,
                        aoiId,
                        after,
                        limit
                ),
                HttpStatus.OK
        );
    }

    @PostMapping("/{id}/pause")
    public ResponseEntity<?> pause(
            @PathVariable UUID id) {

        return response(
                service.pause(id),
                HttpStatus.ACCEPTED
        );
    }

    @PostMapping("/{id}/resume")
    public ResponseEntity<?> resume(
            @PathVariable UUID id,

            @RequestBody(required = false)
            ResumeRequest request) {

        UUID authenticationSessionId =
                request == null
                        ? null
                        : request.authenticationSessionId();

        boolean useLatestImage = request != null
                && Boolean.TRUE.equals(request.useLatestImage());

        return response(
                service.resume(
                        id,
                        authenticationSessionId,
                        useLatestImage
                ),
                HttpStatus.ACCEPTED
        );
    }

    @PostMapping("/{id}/retry")
    public ResponseEntity<?> retry(
            @PathVariable UUID id,

            @RequestBody(required = false)
            RetryRequest request) {

        UUID authenticationSessionId = request == null
                ? null
                : request.authenticationSessionId();

        // Retry normally uses the current image (for example after a Python fix).
        // Explicit false requests the original pinned image instead.
        boolean useLatestImage = request == null
                || !Boolean.FALSE.equals(request.useLatestImage());

        return response(
                service.retry(
                        id,
                        authenticationSessionId,
                        useLatestImage
                ),
                HttpStatus.ACCEPTED
        );
    }

    public record RunAgainRequest(UUID authenticationSessionId,
                                  Integer workers, String jobName) {}

    @PostMapping("/{id}/run-again")
    public ResponseEntity<?> runAgain(@PathVariable UUID id,
                                      @RequestBody RunAgainRequest request) {
        if (request == null || request.authenticationSessionId() == null
                || request.workers() == null || request.workers() < 1
                || request.jobName() == null || request.jobName().isBlank()) {
            throw new IllegalArgumentException("Authentication, workers and job name are required.");
        }
        return response(service.runAgain(id, request.authenticationSessionId(),
                request.workers(), request.jobName()), HttpStatus.ACCEPTED);
    }

    @PostMapping("/{id}/cancel")
    public ResponseEntity<?> cancel(
            @PathVariable UUID id) {

        return response(
                service.cancel(id),
                HttpStatus.ACCEPTED
        );
    }

    @ExceptionHandler({
            HttpMessageNotReadableException.class,
            MethodArgumentTypeMismatchException.class
    })
    public ResponseEntity<?> invalidInput() {

        // Do not echo malformed JSON or internal request-conversion diagnostics.
        return response(
                Map.of(
                        "success", false,
                        "message", "Invalid request body or parameter."
                ),
                HttpStatus.BAD_REQUEST
        );
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<?> invalid(
            IllegalArgumentException exception) {

        return response(
                Map.of(
                        "success", false,
                        "message",
                        exception.getMessage() == null
                                ? "Invalid request."
                                : exception.getMessage()
                ),
                HttpStatus.BAD_REQUEST
        );
    }

    @ExceptionHandler(IllegalStateException.class)
    public ResponseEntity<?> conflict(
            IllegalStateException exception) {

        return response(
                Map.of(
                        "success", false,
                        "message",
                        exception.getMessage() == null
                                ? "Execution unavailable."
                                : exception.getMessage()
                ),
                HttpStatus.CONFLICT
        );
    }

    @ExceptionHandler(NoSuchElementException.class)
    public ResponseEntity<?> missing() {

        return response(
                Map.of(
                        "success", false,
                        "message",
                        "Execution job or AOI execution not found."
                ),
                HttpStatus.NOT_FOUND
        );
    }
}
