package InSAR4SMCore.InSAR4SMExecution.Resources;

import java.util.List;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/execution/resources")
public class InSAR4SMResourceController {
    private final InSAR4SMResourceManager resources;
    private final InSAR4SMComputerUsabilityService usability;

    public InSAR4SMResourceController(InSAR4SMResourceManager resources,
            InSAR4SMComputerUsabilityService usability) {
        this.resources = resources;
        this.usability = usability;
    }

    public record ResourceResponse(InSAR4SMResourceManager.Assessment assessment,
            Integer selectedWorkers, List<InSAR4SMComputerUsabilityService.Indicator> usability) {}

    @GetMapping
    public ResponseEntity<ResourceResponse> refresh(
            @RequestParam(name = "workers", required = false) Integer workers) {
        var assessment = resources.refresh();
        var indicators = workers == null ? List.<InSAR4SMComputerUsabilityService.Indicator>of()
                : usability.estimate(assessment, workers);
        return ResponseEntity.ok().cacheControl(CacheControl.noStore())
                .body(new ResourceResponse(assessment, workers, indicators));
    }
}
