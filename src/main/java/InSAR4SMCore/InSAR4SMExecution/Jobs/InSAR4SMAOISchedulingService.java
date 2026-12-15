package InSAR4SMCore.InSAR4SMExecution.Jobs;

import InSAR4SMCore.InSAR4SMExecution.Acquisition.InSAR4SMDataBatch;
import InSAR4SMCore.InSAR4SMExecution.Acquisition.InSAR4SMDataBatchService.BatchInputs;
import InSAR4SMCore.InSAR4SMExecution.Acquisition.InSAR4SMDataCleanupService;
import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMContainerConfiguration;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMExecutionService.PipelineOutcome;
import InSAR4SMCore.InSAR4SMExecution.Processing.InSAR4SMScientificPipeline.BatchExecution;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayDeque;
import java.util.HashSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Service
public class InSAR4SMAOISchedulingService {

    private static final int PAGE_SIZE = 256;
    private final InSAR4SMExecutionRepository repository;
    private final InSAR4SMContainerConfiguration configuration;
    private final InSAR4SMDataCleanupService cleanup;
    private final double expansionMeters;
    private final ConcurrentMap<UUID, ActiveBatch> active = new ConcurrentHashMap<>();
    private final ConcurrentMap<UUID, Long> preferredSeeds = new ConcurrentHashMap<>();

    public InSAR4SMAOISchedulingService(
            InSAR4SMExecutionRepository repository,
            InSAR4SMContainerConfiguration configuration,
            InSAR4SMDataCleanupService cleanup,
            @Value("${insar4sm.execution.batch-expansion-meters:10000}") double expansionMeters) {
        this.repository = repository;
        this.configuration = configuration;
        this.cleanup = cleanup;
        if (!Double.isFinite(expansionMeters) || expansionMeters < 0) {
            throw new IllegalArgumentException("Invalid batch expansion.");
        }
        this.expansionMeters = expansionMeters;
    }

    public record Selection(InSAR4SMAOIExecution aoi, InSAR4SMDataBatch batch,
                            boolean seed, String batchAoiFile, BatchInputs inputs) {}

    private static final class ActiveBatch {
        final InSAR4SMDataBatch batch;
        final String batchAoiFile;
        final Set<Long> attempted = new HashSet<>();
        final ArrayDeque<InSAR4SMAOIExecution> candidates = new ArrayDeque<>();
        BatchInputs inputs;
        long cursor;
        boolean seedFinished;
        boolean exhausted;
        Selection outstanding;

        ActiveBatch(InSAR4SMDataBatch batch, String batchAoiFile) {
            this.batch = batch;
            this.batchAoiFile = batchAoiFile;
        }
    }

    public synchronized Optional<Selection> next(UUID jobId, LocalDate targetDate) throws IOException {
        Objects.requireNonNull(jobId);
        Objects.requireNonNull(targetDate);
        ActiveBatch state = active.get(jobId);
        if (state != null && state.outstanding != null) return Optional.of(state.outstanding);
        if (state != null && !state.seedFinished) {
            var seed = repository.findAoi(jobId, state.batch.getInitialAoiId()).orElseThrow();
            return Optional.of(select(state, seed, true));
        }
        if (state != null && state.inputs != null && state.batch.isReady()) {
            while (true) {
                if (state.candidates.isEmpty() && !state.exhausted) {
                    var page = repository.findBatchCandidates(jobId, state.batch.getBatchId(), state.cursor, PAGE_SIZE);
                    state.candidates.addAll(page);
                    if (!page.isEmpty()) state.cursor = page.getLast().sequenceNumber();
                    state.exhausted = page.size() < PAGE_SIZE;
                }
                var candidate = state.candidates.pollFirst();
                if (candidate == null) break;
                if (state.attempted.contains(candidate.aoiId())) continue;
                var current = repository.findAoi(jobId, candidate.aoiId());
                if (current.isEmpty() || !pending(current.get())) continue;
                if (current.get().targetDate() != null && !current.get().targetDate().equals(state.batch.getTargetDate())) continue;
                return Optional.of(select(state, current.get(), false));
            }
        }
        if (state != null) {
            repository.nextOutsideBatch(jobId, state.batch.getBatchId())
                    .ifPresent(aoi -> preferredSeeds.put(jobId, aoi.aoiId()));
            closeBatch(jobId, state, true);
        }
        if (repository.findOpenBatch(jobId).isPresent()) {
            throw new IllegalStateException("Persisted batch requires reconciliation before resuming.");
        }
        Long preferred = preferredSeeds.remove(jobId);
        Optional<InSAR4SMAOIExecution> seed = preferred == null ? Optional.empty()
                : repository.findAoi(jobId, preferred).filter(InSAR4SMAOISchedulingService::pending);
        if (seed.isEmpty()) seed = repository.next(jobId);
        if (seed.isEmpty()) return Optional.empty();
        var aoi = seed.get();
        LocalDate date = aoi.targetDate() == null ? targetDate : aoi.targetDate();
        var batch = new InSAR4SMDataBatch(jobId, aoi.aoiId(), aoi.aoiCode(), date);
        String footprint = repository.createBatchFootprint(aoi.aoiId(), expansionMeters);
        repository.createBatch(batch.getBatchId(), jobId, aoi.aoiId(), date, footprint);
        String file = writeFootprint(batch);
        state = new ActiveBatch(batch, file);
        active.put(jobId, state);
        return Optional.of(select(state, aoi, true));
    }

    private Selection select(ActiveBatch state, InSAR4SMAOIExecution aoi, boolean seed) {
        state.outstanding = new Selection(aoi, state.batch, seed, state.batchAoiFile, state.inputs);
        return state.outstanding;
    }

    public synchronized void recordOutcome(Selection selection, BatchExecution execution) {
        Objects.requireNonNull(selection);
        Objects.requireNonNull(execution);
        ActiveBatch state = active.get(selection.batch().getJobId());
        if (state == null || state.outstanding != selection) {
            throw new IllegalStateException("Selection is not active.");
        }
        PipelineOutcome outcome = execution.outcome();
        if (execution.inputs() != null && !execution.inputs().batchId().equals(state.batch.getBatchId())) {
            throw new IllegalArgumentException("Batch inputs mismatch.");
        }
        state.inputs = execution.inputs();
        repository.updateBatchStatus(state.batch.getJobId(), state.batch.getBatchId(), state.batch.getStatus());
        if (outcome == PipelineOutcome.CREDENTIALS_REQUIRED || outcome == PipelineOutcome.CANCELLED) {
            state.outstanding = null;
            if (!selection.seed()) state.candidates.addFirst(selection.aoi());
            return;
        }
        state.attempted.add(selection.aoi().aoiId());
        state.batch.removeCandidate(selection.aoi().aoiId());
        if (selection.seed()) state.seedFinished = true;
        state.outstanding = null;
    }

    public boolean shouldDefer(Selection selection, PipelineOutcome outcome) {
        return !selection.seed() && outcome == PipelineOutcome.INSUFFICIENT_DATA;
    }

    public synchronized boolean hasActiveBatch(UUID jobId) {
        return active.containsKey(jobId);
    }

    public synchronized void finishJob(UUID jobId) {
        ActiveBatch state = active.get(jobId);
        if (state != null) closeBatch(jobId, state, true);
        else if (repository.findOpenBatch(jobId).isPresent()) {
            throw new IllegalStateException("Persisted batch requires reconciliation.");
        }
        preferredSeeds.remove(jobId);
    }

    private void closeBatch(UUID jobId, ActiveBatch state, boolean discardCandidates) {
        if (state.outstanding != null) throw new IllegalStateException("An AOI selection is still active.");
        repository.updateBatchStatus(jobId, state.batch.getBatchId(), InSAR4SMDataBatch.Status.CLEANUP_PENDING);
        cleanup.cleanupBatch(state.batch, discardCandidates);
        repository.updateBatchStatus(jobId, state.batch.getBatchId(), InSAR4SMDataBatch.Status.CLEANED);
        active.remove(jobId, state);
    }

    private String writeFootprint(InSAR4SMDataBatch batch) throws IOException {
        Path root = Path.of(configuration.getManagementDataDirectory()).toAbsolutePath().normalize();
        String relative = "executions/batches/" + batch.getBatchId() + "/batch-aoi.geojson";
        Path file = root.resolve(relative);
        Path current = root;
        for (Path part : root.relativize(file)) {
            current = current.resolve(part);
            if (Files.isSymbolicLink(current)) throw new IOException("Symbolic batch path.");
        }
        Files.createDirectories(file.getParent());
        if (!file.getParent().toRealPath().startsWith(root.toRealPath())) throw new IOException("Batch path escapes shared storage.");
        String geometry = repository.batchFootprintGeoJson(batch.getJobId(), batch.getBatchId());
        Files.writeString(file, "{\"type\":\"FeatureCollection\",\"features\":[{\"type\":\"Feature\",\"properties\":{},\"geometry\":" + geometry + "}]}", java.nio.file.StandardOpenOption.CREATE_NEW);
        return configuration.getContainerDataDirectory() + "/" + relative;
    }

    private static boolean pending(InSAR4SMAOIExecution aoi) {
        return switch (aoi.status()) {
            case QUEUED, INTERRUPTED, CREDENTIALS_REQUIRED -> true;
            default -> false;
        };
    }
}
