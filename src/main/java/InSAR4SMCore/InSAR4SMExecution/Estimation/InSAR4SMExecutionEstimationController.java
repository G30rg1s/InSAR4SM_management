package InSAR4SMCore.InSAR4SMExecution.Estimation;

import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import java.util.Map;
import java.util.Objects;

/** Read-only scenario estimates; does not admit or start execution jobs. */
@RestController
@RequestMapping("/api/execution/estimation")
public class InSAR4SMExecutionEstimationController {
    private final InSAR4SMExecutionTimeEstimator estimator;

    public InSAR4SMExecutionEstimationController(InSAR4SMExecutionTimeEstimator estimator) {
        this.estimator = Objects.requireNonNull(estimator);
    }

    @GetMapping
    public ResponseEntity<InSAR4SMExecutionTimeEstimator.Estimate> estimate(
            @RequestParam("aoiCount") long aoiCount,
            @RequestParam("workers") int workers,
            @RequestParam("assumedAoisPerBatch") int assumedAoisPerBatch) {
        return ResponseEntity.ok().cacheControl(CacheControl.noStore())
                .body(estimator.estimate(aoiCount, workers, assumedAoisPerBatch));
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, Object>> invalid(IllegalArgumentException exception) {
        return ResponseEntity.badRequest().cacheControl(CacheControl.noStore())
                .body(Map.of("success", false, "message", "AOI count, workers and batch size must be positive."));
    }

    @ExceptionHandler(IllegalStateException.class)
    public ResponseEntity<Map<String, Object>> unavailable(IllegalStateException exception) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .cacheControl(CacheControl.noStore())
                .body(Map.of("success", false, "message", "Execution timing statistics are unavailable."));
    }
}
