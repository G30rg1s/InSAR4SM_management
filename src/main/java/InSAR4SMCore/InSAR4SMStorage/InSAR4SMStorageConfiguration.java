package InSAR4SMCore.InSAR4SMStorage;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;

import java.nio.file.Path;

@Configuration
public class InSAR4SMStorageConfiguration {

    private final Path storageRoot;
    private final long recommendedFreeBytes;

    public InSAR4SMStorageConfiguration(
            @Value("${insar4sm.storage.root:/app/data}") String storageRoot,
            @Value("${insar4sm.storage.recommended-free-bytes:5368709120}") long recommendedFreeBytes) {

        if (storageRoot == null || storageRoot.isBlank()) {
            throw new IllegalArgumentException("Storage root must not be empty.");
        }
        if (recommendedFreeBytes <= 0) {
            throw new IllegalArgumentException("Recommended free space must be positive.");
        }

        this.storageRoot = Path.of(storageRoot).toAbsolutePath().normalize();
        this.recommendedFreeBytes = recommendedFreeBytes;
    }

    public Path getStorageRoot() {
        return storageRoot;
    }

    public long getRecommendedFreeBytes() {
        return recommendedFreeBytes;
    }
}
