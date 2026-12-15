package InSAR4SMCore.InSAR4SMExecution.Jobs;

import InSAR4SMCore.InSAR4SMExecution.Configuration
        .InSAR4SMExecutionRequest;

import org.springframework.http.*;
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

    public record ResumeRequest(
            UUID authenticationSessionId) {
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

        return response(
                service.resume(
                        id,
                        authenticationSessionId
                ),
                HttpStatus.ACCEPTED
        );
    }

    @PostMapping("/{id}/cancel")
    public ResponseEntity<?> cancel(
            @PathVariable UUID id) {

        return response(
                service.cancel(id),
                HttpStatus.ACCEPTED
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