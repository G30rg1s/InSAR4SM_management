package InSAR4SMCore.InSAR4SMExecution.Logging;

import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.io.IOException;
import java.util.Locale;

/** API for bounded diagnostic log tails and confirmed log clearing. */
@RestController
@RequestMapping("/api/logs")
public class InSAR4SMLogController {
    private final InSAR4SMLogService logs;

    public InSAR4SMLogController(InSAR4SMLogService logs) {
        this.logs = logs;
    }

    @GetMapping
    public ResponseEntity<InSAR4SMLogService.LogTail> tail(
            @RequestParam(name = "source", defaultValue = "python") String source,
            @RequestParam(name = "lines", defaultValue = "200") int lines) {
        final InSAR4SMLogService.Source selected;
        try {
            selected = InSAR4SMLogService.Source.valueOf(source.toUpperCase(Locale.ROOT));
            if (lines < 1 || lines > 2000) {
                throw new IllegalArgumentException();
            }
        } catch (IllegalArgumentException ex) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "Invalid log source or line limit (1-2000).");
        }
        try {
            return ResponseEntity.ok().cacheControl(CacheControl.noStore())
                    .body(logs.tail(selected, lines));
        } catch (IOException ex) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,
                    "Diagnostic log temporarily unavailable.");
        }
    }
    @PostMapping("/clear")
    public ResponseEntity<InSAR4SMLogService.ClearResult> clearAll(
            @RequestParam(name = "confirmed", defaultValue = "false") boolean confirmed) {
        if (!confirmed) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "Explicit confirmation is required to clear all diagnostic logs.");
        }
        try {
            return ResponseEntity.ok().cacheControl(CacheControl.noStore())
                    .body(logs.clearAll());
        } catch (IOException ex) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,
                    "Diagnostic log clearing did not complete; refresh logs before retrying.");
        }
    }
}
