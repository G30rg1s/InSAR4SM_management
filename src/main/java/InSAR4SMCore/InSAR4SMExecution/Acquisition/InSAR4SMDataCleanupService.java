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
            if (batch.hasActiveAois()) {
                throw new IllegalStateException("Batch still has active AOI reservations.");
            }
            var status = batch.getStatus();
            if (status != InSAR4SMDataBatch.Status.READY
                    && status != InSAR4SMDataBatch.Status.PROCESSING
                    && status != InSAR4SMDataBatch.Status.CLEANUP_PENDING) {
                throw new IllegalStateException("Unsuccessful batch must be retained for retry.");
            }
            if (batch.getProcessedAoiIds().isEmpty()
                    || !batch.getProcessedAoiIds().contains(batch.getInitialAoiId())
                    || batch.hasPendingCoveredAois()) {
                throw new IllegalStateException("Batch has no confirmed seed completion or has pending covered AOIs.");
            }
            assertContainersStopped();
            Path root = storageRoot();
            List<Path> targets = collectTargets(root, id);
            for (Path target : targets) {
                validateTarget(root, target);
            }
            // The legacy flag must never bypass the pending-AOI protection.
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

    /**
     * Call only after the results transaction has returned successfully.
     * The processing worker must retain its AOI lease until this method returns.
     * Batch cleanup refuses to run while any lease is active. Therefore result
     * cleanup can operate on the committed AOI's own output tree without
     * holding the batch-wide monitor during filesystem and Docker operations.
     */
    public boolean cleanupCommittedResult(InSAR4SMDataBatch batch,
            InSAR4SMCore.InSAR4SMExecution.Processing.InSAR4SMProcessingResult result) {
        Objects.requireNonNull(batch);
        Objects.requireNonNull(result);
        synchronized (batch) {
            if (!result.isSuccessful() || result.getAoiId() == null
                    || !batch.isProcessed(result.getAoiId())
                    || !batch.isReady()
                    || !batch.getTargetDate().equals(result.getTargetDate())
                    || !result.getAoiCode().matches("AOI-\\d+-\\d+")
                    || !safeComponent(result.getExecutionId())
                    || !safeComponent(result.getProcessingAttemptId())) {
                throw new IllegalStateException("Result is not confirmed as processed.");
            }
            if (!batch.getActiveAoiIds().contains(result.getAoiId())) {
                // Older serial callers did not hold an AOI lease. Preserve that
                // path only if NO AOI is active, and keep the monitor until
                // cleanup returns so a worker cannot acquire a lease midway.
                if (batch.hasActiveAois()) {
                    throw new IllegalStateException("Committed AOI lease is required during parallel cleanup.");
                }
                return cleanupOwnedResult(batch, result);
            }
        }
        // Current processing worker owns this lease through result persistence,
        // cleanup and scheduler outcome recording. Other AOIs may progress.
        return cleanupOwnedResult(batch, result);
    }

    private boolean cleanupOwnedResult(InSAR4SMDataBatch batch,
            InSAR4SMCore.InSAR4SMExecution.Processing.InSAR4SMProcessingResult result) {
        String suffix = result.getAoiCode() + "/NISAR/" + result.getExecutionId()
                + "/" + result.getProcessingAttemptId();
        String manifest = "processing/batches/" + batch.getBatchId() + "/"
                + suffix + "/processing-result.json";
        if (!manifest.equals(result.getResultManifestPath())) {
            throw new IllegalStateException("Result manifest does not belong to batch.");
        }
        Path root = storageRoot();
        Path target = root.resolve("results").resolve(suffix);
        validateTarget(root, target);
        for (var file : result.getAllOutputFiles()) {
            Path relative = Path.of(file.relativePath());
            if (relative.isAbsolute() || !relative.equals(relative.normalize())
                    || !root.resolve(relative).startsWith(target)) {
                throw new IllegalStateException("Output outside committed attempt.");
            }
        }
        // Only this AOI's batch-scoped processing workspaces establish
        // ownership of previous attempts. Never scan/delete other jobs' results.
        Path attemptsRoot = root.resolve("processing/batches")
                .resolve(batch.getBatchId().toString())
                .resolve(result.getAoiCode()).resolve("NISAR");
        validateTarget(root, attemptsRoot);
        LinkedHashSet<Path> owned = new LinkedHashSet<>();
        owned.add(target);
        if (Files.isDirectory(attemptsRoot, LinkOption.NOFOLLOW_LINKS)) {
            try (Stream<Path> executions = Files.list(attemptsRoot)) {
                for (Path execution : executions.toList()) {
                    String executionId = execution.getFileName().toString();
                    if (!safeComponent(executionId)) continue;
                    validateTarget(root, execution);
                    try (Stream<Path> attempts = Files.list(execution)) {
                        for (Path attempt : attempts.toList()) {
                            String attemptId = attempt.getFileName().toString();
                            if (!safeComponent(attemptId)) continue;
                            validateTarget(root, attempt);
                            owned.add(root.resolve("results").resolve(result.getAoiCode())
                                    .resolve("NISAR").resolve(executionId).resolve(attemptId));
                        }
                    }
                }
            } catch (IOException exception) {
                throw new IllegalStateException("Could not locate owned processing attempts.", exception);
            }
        }
        for (Path path : owned) {
            validateTarget(root, path);
            assertExecutionStopped(path.getParent().getFileName().toString());
        }
        boolean removed = false;
        for (Path path : owned) {
            assertExecutionStopped(path.getParent().getFileName().toString());
            removed |= deleteTree(root, path);
        }
        return removed;
    }

    private static boolean safeComponent(String value) {
        return value.matches("[A-Za-z0-9][A-Za-z0-9_-]{0,100}");
    }

    private void assertExecutionStopped(String executionId) {
        if (containerService.getActiveExecutionIds().contains(executionId)
                || !dockerClient.listContainersCmd().withShowAll(false)
                .withLabelFilter(Map.of("insar4sm.role", "execution",
                        "insar4sm.execution.id", executionId)).exec().isEmpty()) {
            throw new IllegalStateException("Result execution is still active.");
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
