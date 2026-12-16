package InSAR4SMCore.InSAR4SMStorage;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;

@Service
public class InSAR4SMStorageService {

    private final InSAR4SMStorageConfiguration configuration;

    public InSAR4SMStorageService(InSAR4SMStorageConfiguration configuration) {
        this.configuration = configuration;
    }

    public Path getStorageRoot() {
        return configuration.getStorageRoot();
    }

    public StorageSnapshot getStorageSnapshot() throws IOException {
        Path root = getStorageRoot();
        if (!Files.isDirectory(root) || !Files.isReadable(root) || !Files.isWritable(root)) {
            throw new IOException("Storage directory is unavailable or inaccessible: " + root);
        }

        FileStore store = Files.getFileStore(root);
        if (store.isReadOnly()) {
            throw new IOException("Storage filesystem is read-only: " + root);
        }

        long total = store.getTotalSpace();
        long unallocated = store.getUnallocatedSpace();
        long usable = store.getUsableSpace();
        return new StorageSnapshot(root.toString(), total,
                Math.max(0L, total - unallocated), usable,
                configuration.getRecommendedFreeBytes());
    }

    public boolean hasEnoughSpace(long requiredBytes) throws IOException {
        if (requiredBytes < 0) {
            throw new IllegalArgumentException("Required bytes must not be negative.");
        }
        return getStorageSnapshot().usableBytes() >= requiredBytes;
    }

    public void requireAvailableSpace(long requiredBytes) throws IOException {
        if (!hasEnoughSpace(requiredBytes)) {
            throw new IOException("Insufficient usable storage for requested operation: "
                    + requiredBytes + " bytes required.");
        }
    }

    public record StorageSnapshot(
            String storageRoot,
            long totalBytes,
            long usedBytes,
            long usableBytes,
            long recommendedFreeBytes) {

        public boolean isBelowRecommendedSpace() {
            return usableBytes < recommendedFreeBytes;
        }
    }
}
