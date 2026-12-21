package InSAR4SMCore.InSAR4SMManagement;

import InSAR4SMCore.InSAR4SMExecution.Acquisition.DatasetInventoryService;
import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMContainerConfiguration;
import InSAR4SMCore.InSAR4SMExecution.Configuration.InSAR4SMExecutionConfiguration.SatelliteMission;
import InSAR4SMCore.InSAR4SMExecution.Configuration.InSAR4SMExecutionRequest.ExecutionScope;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMExecutionJob;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMExecutionRepository;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMExecutionService;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMExecutionStatus;
import InSAR4SMCore.InSAR4SMExecution.Results.InSAR4SMResultService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Individual job management. File ownership is derived from management DB
 * batch IDs, selected AOIs and exact processing manifests, never from a
 * client-supplied path. Scientific results and their contribution ledger
 * are not modified by this service.
 */
@Service
public class InSAR4SMJobManagementService {

    private static final String NISAR = "NISAR";
    private static final String CLEANED = "CLEANED";
    private static final long MAX_MANIFEST_BYTES = 16L * 1024 * 1024;
    private static final List<String> BATCH_DIRECTORIES =
            List.of("dem", "era5", "sar", "executions", "processing");

    private final InSAR4SMExecutionRepository executionRepository;
    private final InSAR4SMExecutionService executionService;
    private final DatasetInventoryService inventory;
    private final InSAR4SMResultService resultService;
    private final InSAR4SMContainerConfiguration configuration;
    private final JdbcTemplate managementDb;
    private final TransactionTemplate transaction;
    private final ObjectMapper json = new ObjectMapper();

    public InSAR4SMJobManagementService(
            InSAR4SMExecutionRepository executionRepository,
            InSAR4SMExecutionService executionService,
            DatasetInventoryService inventory,
            InSAR4SMResultService resultService,
            InSAR4SMContainerConfiguration configuration,
            JdbcTemplate managementDb,
            PlatformTransactionManager transactionManager) {
        this.executionRepository = Objects.requireNonNull(executionRepository);
        this.executionService = Objects.requireNonNull(executionService);
        this.inventory = Objects.requireNonNull(inventory);
        this.resultService = Objects.requireNonNull(resultService);
        this.configuration = Objects.requireNonNull(configuration);
        this.managementDb = Objects.requireNonNull(managementDb);
        this.transaction = new TransactionTemplate(Objects.requireNonNull(transactionManager));
    }

    public enum DeleteMode {
        TEMPORARY_FILES,
        JOB_AND_TEMPORARY_FILES
    }

    public record DeleteRequest(
            DeleteMode mode,
            boolean confirmed,
            boolean discardRetryData) {
    }

    public record JobSummary(
            InSAR4SMExecutionJob job,
            int batchCount,
            int retainedBatchCount,
            boolean canDeleteTemporaryFiles,
            boolean canDeleteJob,
            boolean requiresDiscardRetryData) {
    }

    public record StorageItem(
            String relativePath,
            long logicalBytes) {
    }

    public record DeletionPreview(
            JobSummary summary,
            List<StorageItem> files,
            long estimatedReclaimableBytes,
            boolean scientificResultsPreserved,
            boolean unattributedResultOutputsExcluded,
            boolean registeredResultOutputsProtected) {

        public DeletionPreview {
            files = List.copyOf(files);
        }
    }

    public record DeletionResult(
            UUID jobId,
            DeleteMode mode,
            int removedDirectories,
            long estimatedRemovedBytes,
            int inventoryRecordsMarkedMissing,
            boolean jobHistoryDeleted,
            boolean scientificResultsPreserved,
            boolean unattributedResultOutputsExcluded) {
    }

    private record BatchInfo(UUID id, String status, int number) {
        boolean retained() {
            return !CLEANED.equals(status);
        }
    }

    private record DeletionPlan(
            Path root,
            List<BatchInfo> batches,
            List<Path> targets,
            List<StorageItem> files,
            long bytes,
            boolean registeredResultOutputsProtected) {
    }

    /**
     * Keep the job listing lightweight. Exact batch-owned storage is
     * calculated when the user requests the individual deletion preview.
     */
    public List<JobSummary> list(int limit) {
        return list(limit, null);
    }

    public List<JobSummary> list(int limit, String search) {
        int bounded = Math.max(1, Math.min(limit, 100));
        String term = search == null ? "" : search.strip();
        boolean idle = idleForManagement(executionService.availability());
        List<UUID> ids = managementDb.query("""
                SELECT id FROM execution_jobs
                WHERE scope=? AND mission=?
                  AND (strpos(lower(COALESCE(job_name,'')), lower(?)) > 0
                       OR strpos(lower(id::text), lower(?)) > 0 OR ? = '')
                ORDER BY created_at DESC, id
                LIMIT ?
                """, (row, index) -> row.getObject("id", UUID.class),
                ExecutionScope.SELECTED_AOIS.name(), NISAR, term, term, term, bounded);
        List<JobSummary> jobs = new ArrayList<>();
        for (UUID id : ids) {
            executionRepository.find(id).filter(InSAR4SMJobManagementService::isIndividualNisar)
                    .ifPresent(job -> jobs.add(summarize(job, batches(id), idle)));
        }
        return List.copyOf(jobs);
    }

    public JobSummary get(UUID jobId) {
        var job = loadJob(jobId);
        return summarize(job, batches(jobId),
                idleForManagement(executionService.availability()));
    }

    /** Read-only estimate. Active file sizes may change before a later request. */
    public DeletionPreview preview(UUID jobId) throws IOException {
        var job = loadJob(jobId);
        var plan = plan(job);
        var summary = summarize(job, plan.batches(),
                idleForManagement(executionService.availability()));
        return new DeletionPreview(summary, plan.files(), plan.bytes(),
                true, true, plan.registeredResultOutputsProtected());
    }

    /**
     * The same lifecycle monitor is used by start, retry and resume in the
     * execution service. Hold it for the destructive operation so a new
     * worker or authentication preflight cannot start during deletion.
     */
    public DeletionResult delete(UUID jobId, DeleteRequest request) throws IOException {
        Objects.requireNonNull(jobId, "Job ID is required.");
        if (request == null || request.mode() == null || !request.confirmed()) {
            throw new IllegalArgumentException("An explicit deletion mode and confirmation are required.");
        }

        synchronized (executionService) {
            requireIdle();
            InSAR4SMExecutionJob job = loadJob(jobId);
            if (!job.status().isTerminal() || executionService.isJobReserved(jobId)
                    || executionRepository.findRunningAoi(jobId).isPresent()) {
                throw new IllegalStateException("Active, paused or interrupted jobs cannot be deleted.");
            }

            var batchList = batches(jobId);
            boolean retained = batchList.stream().anyMatch(BatchInfo::retained);
            boolean retryable = job.failedAois() > 0;
            boolean deleteHistory = request.mode() == DeleteMode.JOB_AND_TEMPORARY_FILES;

            if (!deleteHistory && retained) {
                throw new IllegalStateException(
                        "Retained batch data cannot be deleted while leaving the job available for retry.");
            }
            if (deleteHistory && (retained || retryable) && !request.discardRetryData()) {
                throw new IllegalArgumentException(
                        "Confirm that the job and its retained retry data will be permanently discarded.");
            }

            // Resolve ownership and inspect all existing targets before the
            // first database status change or filesystem deletion.
            DeletionPlan plan = plan(job);
            if (!plan.batches().equals(batchList)) {
                throw new IllegalStateException("Job batches changed; reload the deletion preview.");
            }

            requireIdle();
            if (deleteHistory) {
                // A durable terminal marker prevents retry if file removal
                // is interrupted. The history remains until deletion succeeds.
                executionRepository.jobStatus(jobId, InSAR4SMExecutionStatus.CANCELLED,
                        "Job deletion requested; retry disabled until deletion is completed");
            }

            // Prevent inventory reuse before removing its physical files.
            for (BatchInfo batch : plan.batches()) {
                inventory.markBatchUnavailable(batch.id());
            }

            int directories = 0;
            long bytes = 0;
            for (Path target : plan.targets()) {
                requireIdle();
                long size = deleteTree(plan.root(), target);
                if (size >= 0) {
                    directories++;
                    bytes = Math.addExact(bytes, size);
                }
            }

            int missing = 0;
            for (BatchInfo batch : plan.batches()) {
                missing = Math.addExact(missing, inventory.markBatchMissing(batch.id()));
            }

            if (deleteHistory) {
                deleteManagementHistory(jobId);
            }

            return new DeletionResult(jobId, request.mode(), directories, bytes, missing,
                    deleteHistory, true, true);
        }
    }

    private InSAR4SMExecutionJob loadJob(UUID jobId) {
        Objects.requireNonNull(jobId, "Job ID is required.");
        var job = executionService.get(jobId);
        if (!isIndividualNisar(job)) {
            throw new IllegalArgumentException("Only Individual NISAR jobs are managed here.");
        }
        return job;
    }

    private static boolean isIndividualNisar(InSAR4SMExecutionJob job) {
        return job.scope() == ExecutionScope.SELECTED_AOIS
                && job.configuration().getSatelliteMission() == SatelliteMission.NISAR;
    }

    private List<BatchInfo> batches(UUID jobId) {
        return managementDb.query("""
                SELECT batch_id,status,batch_number
                FROM execution_batches
                WHERE job_id=?
                ORDER BY batch_number,batch_id
                """, (row, index) -> new BatchInfo(
                row.getObject("batch_id", UUID.class), row.getString("status"), row.getInt("batch_number")), jobId);
    }

    private Set<String> selectedAoiCodes(UUID jobId, BatchInfo batch) {
        Set<String> codes = new LinkedHashSet<>(managementDb.queryForList("""
                SELECT e.aoi_code FROM aoi_executions e
                JOIN execution_batches b ON b.job_id=e.job_id
                WHERE e.job_id=? AND b.batch_id=?
                ORDER BY CASE WHEN e.batch_number=b.batch_number
                                   OR e.aoi_id=b.seed_aoi_id THEN 0 ELSE 1 END, e.seq
                """, String.class, jobId, batch.id()));
        for (String code : codes) {
            if (code == null || !code.matches("AOI-\\d+-\\d+")) {
                throw new IllegalStateException("Invalid AOI identifier in execution history.");
            }
        }
        return codes;
    }

    private JobSummary summarize(InSAR4SMExecutionJob job, List<BatchInfo> batches, boolean idle) {
        int retained = (int) batches.stream().filter(BatchInfo::retained).count();
        boolean deletable = idle && job.status().isTerminal()
                && !executionService.isJobReserved(job.id())
                && executionRepository.findRunningAoi(job.id()).isEmpty();
        return new JobSummary(job, batches.size(), retained,
                deletable && retained == 0,
                deletable,
                retained > 0 || job.failedAois() > 0);
    }

    private static boolean idleForManagement(Map<String, Object> status) {
        if (!Boolean.TRUE.equals(status.get("scientificContainersIdle"))
                || !Boolean.FALSE.equals(status.get("executionRunning"))
                || !Boolean.FALSE.equals(status.get("authenticationPreflightRunning"))) {
            return false;
        }
        for (String key : List.of("giscoRunning", "osmRunning", "gridRunning",
                "administrativeRunning", "aoiRunning", "soilgridsRunning")) {
            if (Boolean.TRUE.equals(status.get(key))) return false;
        }
        return true;
    }

    private void requireIdle() {
        if (!idleForManagement(executionService.availability())) {
            throw new IllegalStateException("Stop active executions and acquisitions before deleting files.");
        }
    }

    private DeletionPlan plan(InSAR4SMExecutionJob job) throws IOException {
        Path root = storageRoot();
        List<BatchInfo> batchList = batches(job.id());

        Set<Path> acquisitionTargets = new LinkedHashSet<>();
        Set<Path> processingTargets = new LinkedHashSet<>();
        Set<Path> resultTargets = new LinkedHashSet<>();

        for (BatchInfo batch : batchList) {
            Set<String> codes = selectedAoiCodes(job.id(), batch);
            Set<Path> ownedAcquisition = new LinkedHashSet<>();
            String id = batch.id().toString();
            for (String directory : BATCH_DIRECTORIES) {
                Path target = root.resolve(directory).resolve("batches").resolve(id);
                validateDirectory(root, target);
                if ("processing".equals(directory)) {
                    processingTargets.add(target);
                } else {
                    ownedAcquisition.add(target);
                }
            }

            for (String code : codes) {
                Path sarRoot = root.resolve("sar").resolve(code).resolve(NISAR);
                for (Path workspace : childDirectories(root, sarRoot)) {
                    if (isSarWorkspace(workspace.getFileName().toString(), batch.id())) {
                        ownedAcquisition.add(workspace);
                    }
                }
                collectResultTargets(root, batch.id(), code, resultTargets);
            }

            // All inventory entries selected by the batch must point inside
            // these exact owned acquisition directories. Never remove a
            // shared artifact just because its metadata mentions an AOI.
            validateInventoryOwnership(root, batch.id(), codes, ownedAcquisition);
            acquisitionTargets.addAll(ownedAcquisition);
        }

        boolean registeredResultOutputsProtected = false;
        if (!resultTargets.isEmpty()) {
            // Previous versions could register result files in the results DB.
            // Protect all such outputs for this job; delete only unregistered,
            // manifest-proven temporary directories under the new layout.
            registeredResultOutputsProtected = !resultService.findByJob(job.id(), 1, 0).isEmpty();
            if (registeredResultOutputsProtected) resultTargets.clear();
        }

        // Delete matched result outputs before their ownership manifests.
        LinkedHashSet<Path> ordered = new LinkedHashSet<>();
        ordered.addAll(resultTargets);
        ordered.addAll(acquisitionTargets);
        ordered.addAll(processingTargets);

        List<StorageItem> files = new ArrayList<>();
        long bytes = 0;
        for (Path target : ordered) {
            validateDirectory(root, target);
            if (Files.notExists(target, LinkOption.NOFOLLOW_LINKS)) continue;
            long size = treeBytes(root, target);
            bytes = Math.addExact(bytes, size);
            files.add(new StorageItem(relative(root, target), size));
        }
        files.sort(Comparator.comparing(StorageItem::relativePath));
        return new DeletionPlan(root, List.copyOf(batchList), List.copyOf(ordered),
                List.copyOf(files), bytes, registeredResultOutputsProtected);
    }

    private static boolean isSarWorkspace(String name, UUID batchId) {
        return name.matches("\\d{8}T\\d{6}_\\d{8}T\\d{6}_m\\d+_n\\d+_batch_" + batchId);
    }

    private void validateInventoryOwnership(Path root, UUID batchId, Set<String> selectedAois,
                                            Set<Path> acquisitionTargets) throws IOException {
        for (var dataset : inventory.findBatchDatasets(batchId)) {
            Path relative = Path.of(dataset.relativePath());
            if (relative.isAbsolute() || !relative.equals(relative.normalize())) {
                throw new IOException("Noncanonical batch inventory path.");
            }
            Path owned = root.resolve(relative);
            verifyPath(root, owned);
            // After normal cleanup the indexed local SAR workspace may no
            // longer exist, so it was not found by directory enumeration.
            // Its precise, batch-qualified path is still safe to recognize.
            if (relative.getNameCount() == 5
                    && "sar".equals(relative.getName(0).toString())
                    && selectedAois.contains(relative.getName(1).toString())
                    && NISAR.equals(relative.getName(2).toString())
                    && isSarWorkspace(relative.getName(3).toString(), batchId)) {
                Path workspace = owned.getParent();
                validateDirectory(root, workspace);
                acquisitionTargets.add(workspace);
            }
            if (acquisitionTargets.stream().noneMatch(directory ->
                    owned.startsWith(directory) && !owned.equals(directory))) {
                throw new IOException("Inventory references a file outside the known batch directories.");
            }
            if (Files.exists(owned, LinkOption.NOFOLLOW_LINKS)
                    && !Files.isRegularFile(owned, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("Batch inventory path is not a regular file.");
            }
        }
    }

    private void collectResultTargets(Path root, UUID batchId, String aoiCode,
                                      Set<Path> targets) throws IOException {
        Path sensor = root.resolve("processing/batches").resolve(batchId.toString())
                .resolve(aoiCode).resolve(NISAR);
        for (Path executionDirectory : childDirectories(root, sensor)) {
            String executionId = executionDirectory.getFileName().toString();
            if (!canonicalUuid(executionId)) continue;

            for (Path attempt : childDirectories(root, executionDirectory)) {
                String attemptId = attempt.getFileName().toString();
                if (!canonicalUuid(attemptId)) continue;

                Path request = attempt.resolve("processing-request.json");
                verifyPath(root, request);
                if (Files.notExists(request, LinkOption.NOFOLLOW_LINKS)) continue;
                if (!Files.isRegularFile(request, LinkOption.NOFOLLOW_LINKS)
                        || Files.size(request) > MAX_MANIFEST_BYTES) {
                    continue; // An unverified manifest cannot authorize result removal.
                }

                String suffix = aoiCode + "/" + NISAR + "/" + executionId + "/" + attemptId;
                Path output = root.resolve("results").resolve(suffix);
                String containerRoot = configuration.getContainerDataDirectory();
                JsonNode manifest;
                try (var input = Files.newInputStream(request, LinkOption.NOFOLLOW_LINKS)) {
                    manifest = json.readTree(input);
                } catch (IOException invalidManifest) {
                    // Preserve outputs without a readable and matching ownership record.
                    continue;
                }
                if (manifest == null || !manifest.isObject()
                        || !aoiCode.equals(manifest.path("aoiCode").asText())
                        || !NISAR.equals(manifest.path("satelliteMission").asText())
                        || !NISAR.equals(manifest.path("sensor").asText())
                        || !executionId.equals(manifest.path("executionId").asText())
                        || !attemptId.equals(manifest.path("processingAttemptId").asText())
                        || !(containerRoot + "/results/" + suffix)
                        .equals(manifest.path("resultsDirectory").asText())
                        || !(containerRoot + "/processing/batches/" + batchId + "/"
                        + suffix + "/processing-result.json")
                        .equals(manifest.path("resultManifest").asText())) {
                    continue;
                }
                validateDirectory(root, output);
                if (Files.exists(output, LinkOption.NOFOLLOW_LINKS)) targets.add(output);
            }
        }
    }

    private static boolean canonicalUuid(String value) {
        try {
            return UUID.fromString(value).toString().equals(value);
        } catch (IllegalArgumentException exception) {
            return false;
        }
    }

    private List<Path> childDirectories(Path root, Path parent) throws IOException {
        validateDirectory(root, parent);
        if (Files.notExists(parent, LinkOption.NOFOLLOW_LINKS)) return List.of();

        try (var children = Files.list(parent)) {
            return children
                    .filter(path -> Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS))
                    .sorted()
                    .toList();
        }
    }

    private Path storageRoot() throws IOException {
        Path root = Path.of(configuration.getManagementDataDirectory())
                .toAbsolutePath().normalize();
        if (!Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS)
                || !root.toRealPath().equals(root)) {
            throw new IOException("Shared storage is inaccessible or not a real directory.");
        }
        return root;
    }

    private static String relative(Path root, Path path) {
        return root.relativize(path).toString().replace('\\', '/');
    }

    /**
     * Reject links and paths outside the configured data root. No client
     * request is permitted to specify a filesystem path.
     */
    private static void verifyPath(Path root, Path path) throws IOException {
        if (!path.isAbsolute() || !path.equals(path.normalize())
                || !path.startsWith(root) || path.equals(root)) {
            throw new IOException("Unsafe job storage path.");
        }
        Path current = root;
        for (Path part : root.relativize(path)) {
            current = current.resolve(part);
            if (Files.isSymbolicLink(current)) {
                throw new IOException("Symbolic job storage paths are forbidden.");
            }
        }
    }

    private static void validateDirectory(Path root, Path path) throws IOException {
        verifyPath(root, path);
        if (!Files.notExists(path, LinkOption.NOFOLLOW_LINKS)
                && !Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Expected a job-owned directory.");
        }
    }

    /**
     * Count logical file sizes rather than relying on stale inventory byte
     * counts. Sparse files and hard links may change actual reclaimed space.
     */
    private static long treeBytes(Path root, Path target) throws IOException {
        validateDirectory(root, target);
        long[] bytes = {0L};
        Files.walkFileTree(target, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult preVisitDirectory(Path directory, BasicFileAttributes attributes)
                    throws IOException {
                validateDirectory(root, directory);
                if (Thread.currentThread().isInterrupted()) throw new IOException("Storage inspection interrupted.");
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) throws IOException {
                verifyPath(root, file);
                if (!attributes.isRegularFile() || Thread.currentThread().isInterrupted()) {
                    throw new IOException("Invalid or interrupted job storage inspection.");
                }
                bytes[0] = Math.addExact(bytes[0], attributes.size());
                return FileVisitResult.CONTINUE;
            }
        });
        return bytes[0];
    }

    /** Returns -1 if already absent, otherwise the logical bytes removed. */
    private static long deleteTree(Path root, Path target) throws IOException {
        validateDirectory(root, target);
        if (Files.notExists(target, LinkOption.NOFOLLOW_LINKS)) return -1;

        long[] bytes = {0L};
        Files.walkFileTree(target, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult preVisitDirectory(Path directory, BasicFileAttributes attributes)
                    throws IOException {
                validateDirectory(root, directory);
                if (Thread.currentThread().isInterrupted()) throw new IOException("Job deletion interrupted.");
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) throws IOException {
                verifyPath(root, file);
                if (!attributes.isRegularFile() || Thread.currentThread().isInterrupted()) {
                    throw new IOException("Invalid or interrupted job deletion.");
                }
                long size = attributes.size();
                Files.delete(file);
                bytes[0] = Math.addExact(bytes[0], size);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult postVisitDirectory(Path directory, IOException exception)
                    throws IOException {
                if (exception != null) throw exception;
                validateDirectory(root, directory);
                if (Thread.currentThread().isInterrupted()) throw new IOException("Job deletion interrupted.");
                Files.delete(directory);
                return FileVisitResult.CONTINUE;
            }
        });
        if (!Files.notExists(target, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Job directory has not been fully removed.");
        }
        return bytes[0];
    }

    private void deleteManagementHistory(UUID jobId) {
        transaction.executeWithoutResult(status -> {
            String current = managementDb.query("""
                    SELECT status FROM execution_jobs WHERE id=? FOR UPDATE
                    """, (row, index) -> row.getString(1), jobId)
                    .stream().findFirst()
                    .orElseThrow(() -> new IllegalStateException("Execution job no longer exists."));
            if (!InSAR4SMExecutionStatus.CANCELLED.name().equals(current)) {
                throw new IllegalStateException("Job deletion state changed.");
            }
            // Respect foreign keys. These tables belong to insar4sm_management.
            managementDb.update("DELETE FROM execution_progress_history WHERE job_id=?", jobId);
            managementDb.update("DELETE FROM execution_progress WHERE job_id=?", jobId);
            managementDb.update("DELETE FROM execution_stage_history WHERE job_id=?", jobId);
            managementDb.update("DELETE FROM execution_batches WHERE job_id=?", jobId);
            managementDb.update("DELETE FROM aoi_executions WHERE job_id=?", jobId);
            int removed = managementDb.update("DELETE FROM execution_jobs WHERE id=?", jobId);
            if (removed != 1) throw new IllegalStateException("Job history deletion rejected.");
        });
        // Never issue DELETE against insar4sm_results, its daily aggregates or ledger.
    }
}
