package InSAR4SMCore.InSAR4SMManagement;

import InSAR4SMCore.InSAR4SMManagement.InSAR4SMJobManagementService.DeleteRequest;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

import java.io.IOException;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.UUID;

/**
 * Individual job management API. All storage ownership, lifecycle guards
 * and deletion confirmation checks are enforced by the service.
 */
@RestController
@RequestMapping("/api/management/jobs")
public class InSAR4SMJobManagementController {

    private final InSAR4SMJobManagementService service;

    public InSAR4SMJobManagementController(InSAR4SMJobManagementService service) {
        this.service = Objects.requireNonNull(service);
    }

    private static <T> ResponseEntity<T> response(T body, HttpStatus status) {
        return ResponseEntity.status(status)
                .cacheControl(CacheControl.noStore())
                .body(body);
    }

    @GetMapping
    public ResponseEntity<?> list(
            @RequestParam(defaultValue = "25") int limit,
            @RequestParam(name = "search", required = false) String search) {
        return response(service.list(limit, search), HttpStatus.OK);
    }

    public ResponseEntity<?> list(int limit) {
        return list(limit, null);
    }

    @GetMapping("/{id}")
    public ResponseEntity<?> get(@PathVariable UUID id) {
        return response(service.get(id), HttpStatus.OK);
    }

    /** Read-only preview; never removes files or changes job status. */
    @GetMapping("/{id}/deletion-preview")
    public ResponseEntity<?> preview(@PathVariable UUID id) throws IOException {
        return response(service.preview(id), HttpStatus.OK);
    }

    /**
     * Explicit user-confirmed action. The service revalidates the job and
     * filesystem before deleting anything. No client-supplied paths.
     */
    @PostMapping("/{id}/delete")
    public ResponseEntity<?> delete(
            @PathVariable UUID id,
            @RequestBody DeleteRequest request) throws IOException {
        return response(service.delete(id, request), HttpStatus.OK);
    }

    @ExceptionHandler({
            HttpMessageNotReadableException.class,
            MethodArgumentTypeMismatchException.class
    })
    public ResponseEntity<?> invalidInput() {
        return error(HttpStatus.BAD_REQUEST, "Invalid request body or parameter.");
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<?> invalid(IllegalArgumentException exception) {
        return error(HttpStatus.BAD_REQUEST,
                messageOrDefault(exception, "Invalid management request."));
    }

    @ExceptionHandler(NoSuchElementException.class)
    public ResponseEntity<?> missing() {
        return error(HttpStatus.NOT_FOUND, "Execution job not found.");
    }

    @ExceptionHandler(IllegalStateException.class)
    public ResponseEntity<?> conflict(IllegalStateException exception) {
        return error(HttpStatus.CONFLICT,
                messageOrDefault(exception, "Job management operation is unavailable."));
    }

    @ExceptionHandler(IOException.class)
    public ResponseEntity<?> storageFailure() {
        // Do not expose server filesystem paths or internals. A failed
        // deletion may have removed some files; the user must refresh
        // the preview before repeating the confirmed operation.
        return error(HttpStatus.CONFLICT,
                "Storage inspection or deletion did not complete. Refresh the job details and deletion preview before retrying.");
    }

    private static ResponseEntity<?> error(HttpStatus status, String message) {
        return response(Map.of("success", false, "message", message), status);
    }

    private static String messageOrDefault(RuntimeException exception, String fallback) {
        String message = exception.getMessage();
        return message == null || message.isBlank() ? fallback : message;
    }
}
