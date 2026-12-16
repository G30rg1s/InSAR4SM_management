package InSAR4SMCore.InSAR4SMStorage;

import InSAR4SMCore.InSAR4SMStorage.InSAR4SMStorageService.StorageSnapshot;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;

/**
 * Read-only storage API for the Individual management dashboard.
 * Measurements refer to the filesystem mounted at the configured data root.
 */
@RestController
@RequestMapping("/api/management/storage")
public class InSAR4SMStorageController {

    private final InSAR4SMStorageService storageService;

    public InSAR4SMStorageController(InSAR4SMStorageService storageService) {
        this.storageService = Objects.requireNonNull(storageService);
    }

    public record StorageResponse(
            String storageRoot,
            long totalBytes,
            long usedBytes,
            long usableBytes,
            long recommendedFreeBytes,
            boolean belowRecommendedSpace) {

        private static StorageResponse from(StorageSnapshot snapshot) {
            return new StorageResponse(
                    snapshot.storageRoot(),
                    snapshot.totalBytes(),
                    snapshot.usedBytes(),
                    snapshot.usableBytes(),
                    snapshot.recommendedFreeBytes(),
                    snapshot.isBelowRecommendedSpace()
            );
        }
    }

    @GetMapping
    public ResponseEntity<StorageResponse> getStorage() throws IOException {
        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(StorageResponse.from(storageService.getStorageSnapshot()));
    }

    @ExceptionHandler(IOException.class)
    public ResponseEntity<Map<String, Object>> unavailable() {
        // Never substitute another disk or present an inaccessible mount
        // as a filesystem with zero free bytes.
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .cacheControl(CacheControl.noStore())
                .body(Map.of(
                        "success", false,
                        "message", "The configured storage is unavailable or inaccessible."
                ));
    }
}
