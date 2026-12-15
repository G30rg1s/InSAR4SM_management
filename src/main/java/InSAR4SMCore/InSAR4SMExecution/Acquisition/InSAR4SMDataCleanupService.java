package InSAR4SMCore.InSAR4SMExecution.Acquisition;

import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMContainerConfiguration;
import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMContainerService;
import com.github.dockerjava.api.DockerClient;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Stream;

@Service
public class InSAR4SMDataCleanupService {

    private final InSAR4SMContainerConfiguration configuration;
    private final InSAR4SMContainerService containerService;
    private final DatasetInventoryService inventoryService;
    private final DockerClient dockerClient;

    public InSAR4SMDataCleanupService(
            InSAR4SMContainerConfiguration configuration,
            InSAR4SMContainerService containerService,
            DatasetInventoryService inventoryService,
            @Qualifier("inSAR4SMImagePullClient") DockerClient dockerClient) {
        this.configuration = configuration;
        this.containerService = containerService;
        this.inventoryService = inventoryService;
        this.dockerClient = dockerClient;
    }

    public record CleanupResult(UUID batchId, int removedDirectories,
                                int unavailableRecords, int missingRecords) {}

    public CleanupResult cleanupBatch(InSAR4SMDataBatch batch) {
        return cleanupBatch(batch, false);
    }

    public CleanupResult cleanupBatch(InSAR4SMDataBatch batch,
                                      boolean discardPendingCandidates) {
        Objects.requireNonNull(batch, "Batch is required.");
        synchronized (batch) {
            UUID id = batch.getBatchId();
            if (batch.isCleaned()) {
                return new CleanupResult(id, 0, 0, 0);
            }
            assertContainersStopped();
            Path root = storageRoot();
            List<Path> targets = collectTargets(root, id);
            for (Path target : targets) {
                validateTarget(root, target);
            }
            if (discardPendingCandidates
                    && batch.getStatus() != InSAR4SMDataBatch.Status.CLEANUP_PENDING) {
                batch.invalidateCoverage();
            }
            batch.markCleanupPending();
            int unavailable = inventoryService.markBatchUnavailable(id);
            int removed = 0;
            for (Path target : targets) {
                assertContainersStopped();
                if (deleteTree(root, target)) {
                    removed++;
                }
            }
            assertContainersStopped();
            int missing = inventoryService.markBatchMissing(id);
            batch.markCleaned();
            return new CleanupResult(id, removed, unavailable, missing);
        }
    }

    private void assertContainersStopped() {
        if (containerService.getActiveExecutionCount() != 0) {
            throw new IllegalStateException("Scientific executions are still active.");
        }
        if (!dockerClient.listContainersCmd()
                .withShowAll(false)
                .withLabelFilter(Map.of("insar4sm.role", "execution"))
                .exec().isEmpty()) {
            throw new IllegalStateException("Scientific containers are still running.");
        }
    }

    private Path storageRoot() {
        Path root = Path.of(configuration.getManagementDataDirectory())
                .toAbsolutePath().normalize();
        try {
            if (!Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS)
                    || !root.toRealPath().equals(root)) {
                throw new IllegalStateException("Shared storage root is not a real directory.");
            }
            return root;
        } catch (IOException exception) {
            throw new IllegalStateException("Could not verify shared storage.", exception);
        }
    }

    private List<Path> collectTargets(Path root, UUID batchId) {
        String id = batchId.toString();
        LinkedHashSet<Path> targets = new LinkedHashSet<>();
        for (String directory : List.of("dem", "era5", "sar", "processing", "executions")) {
            targets.add(root.resolve(directory).resolve("batches").resolve(id));
        }
        Path sarRoot = root.resolve("sar");
        validateTarget(root, sarRoot);
        if (Files.notExists(sarRoot, LinkOption.NOFOLLOW_LINKS)) {
            return List.copyOf(targets);
        }
        try (Stream<Path> aois = Files.list(sarRoot)) {
            for (Path aoi : aois.toList()) {
                if (!aoi.getFileName().toString().matches("AOI-\\d+-\\d+")) {
                    continue;
                }
                validateTarget(root, aoi);
                Path nisar = aoi.resolve("NISAR");
                validateTarget(root, nisar);
                if (Files.notExists(nisar, LinkOption.NOFOLLOW_LINKS)) {
                    continue;
                }
                try (Stream<Path> workspaces = Files.list(nisar)) {
                    for (Path workspace : workspaces.toList()) {
                        if (workspace.getFileName().toString().matches(
                                "\\d{8}T\\d{6}_\\d{8}T\\d{6}_m\\d+_n\\d+_batch_" + id)) {
                            targets.add(workspace);
                        }
                    }
                }
            }
        } catch (IOException exception) {
            throw new IllegalStateException("Could not locate batch workspaces.", exception);
        }
        return new ArrayList<>(targets);
    }

    private void validateTarget(Path root, Path target) {
        if (!target.isAbsolute() || !target.equals(target.normalize())
                || !target.startsWith(root) || target.equals(root)) {
            throw new IllegalArgumentException("Unsafe cleanup path.");
        }
        Path current = root;
        for (Path part : root.relativize(target)) {
            current = current.resolve(part);
            if (Files.isSymbolicLink(current)) {
                throw new IllegalStateException("Symbolic cleanup paths are forbidden.");
            }
            if (Files.exists(current, LinkOption.NOFOLLOW_LINKS)
                    && !Files.isDirectory(current, LinkOption.NOFOLLOW_LINKS)) {
                throw new IllegalStateException("Cleanup path is not a directory.");
            }
        }
    }

    private boolean deleteTree(Path root, Path target) {
        validateTarget(root, target);
        if (Files.notExists(target, LinkOption.NOFOLLOW_LINKS)) {
            return false;
        }
        try {
            Files.walkFileTree(target, new SimpleFileVisitor<Path>() {
                @Override
                public FileVisitResult preVisitDirectory(Path directory,
                                                         BasicFileAttributes attributes)
                        throws IOException {
                    if (Thread.currentThread().isInterrupted()) {
                        throw new IOException("Cleanup interrupted.");
                    }
                    validateTarget(root, directory);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attributes)
                        throws IOException {
                    if (Thread.currentThread().isInterrupted()) {
                        throw new IOException("Cleanup interrupted.");
                    }
                    Files.delete(file);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path directory, IOException exception)
                        throws IOException {
                    if (exception != null) {
                        throw exception;
                    }
                    Files.delete(directory);
                    return FileVisitResult.CONTINUE;
                }
            });
            if (!Files.notExists(target, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("Cleanup directory still exists.");
            }
            return true;
        } catch (IOException exception) {
            throw new IllegalStateException("Batch cleanup failed; retry required.", exception);
        }
    }
}
