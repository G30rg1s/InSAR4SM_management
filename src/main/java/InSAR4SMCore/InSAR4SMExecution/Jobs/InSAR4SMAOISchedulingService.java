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
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

@Service
public class InSAR4SMAOISchedulingService {

    private static final int PAGE_SIZE = 256;
    private static final String CHECKPOINT = "scheduler.properties";

    private final InSAR4SMExecutionRepository repository;
    private final InSAR4SMContainerConfiguration configuration;
    private final InSAR4SMDataCleanupService cleanup;
    private final double expansionMeters;
    private final long intervalNanos;
    private final Map<UUID, ActiveBatch> active = new HashMap<>();
    private final Map<UUID, ActiveBatch> predictive = new HashMap<>();
    private final Map<UUID, Long> preferredSeeds = new HashMap<>();
    private Long lastCleanupNanos;

    public InSAR4SMAOISchedulingService(
            InSAR4SMExecutionRepository repository,
            InSAR4SMContainerConfiguration configuration,
            InSAR4SMDataCleanupService cleanup,
            @Value("${insar4sm.execution.batch-expansion-meters:10000}") double expansionMeters,
            @Value("${insar4sm.execution.batch-interval-seconds:5}") long intervalSeconds) {
        this.repository = Objects.requireNonNull(repository);
        this.configuration = Objects.requireNonNull(configuration);
        this.cleanup = Objects.requireNonNull(cleanup);
        if (!Double.isFinite(expansionMeters) || expansionMeters < 0) {
            throw new IllegalArgumentException("Invalid batch expansion.");
        }
        if (intervalSeconds < 0 || intervalSeconds > Long.MAX_VALUE / 1_000_000_000L) {
            throw new IllegalArgumentException("Invalid batch interval.");
        }
        this.expansionMeters = expansionMeters;
        this.intervalNanos = TimeUnit.SECONDS.toNanos(intervalSeconds);
    }

    public record Selection(InSAR4SMAOIExecution aoi, InSAR4SMDataBatch batch,
                            boolean seed, String batchAoiFile, BatchInputs inputs) {}

    /** A new batch cannot be opened while the current batch must be retained. */
    public static final class RetainedBatchException extends IllegalStateException {
        private final UUID batchId;
        private final PipelineOutcome outcome;

        private RetainedBatchException(UUID batchId, PipelineOutcome outcome, String message) {
            super(message);
            this.batchId = batchId;
            this.outcome = outcome;
        }

        public UUID getBatchId() { return batchId; }
        public PipelineOutcome getOutcome() { return outcome; }
    }

    private record Blocked(long aoiId, boolean seed, PipelineOutcome outcome) {}

    private static final class ActiveBatch {
        final InSAR4SMDataBatch batch;
        final String batchAoiFile;
        final Set<Long> attempted = new HashSet<>();
        final ArrayDeque<InSAR4SMAOIExecution> candidates = new ArrayDeque<>();
        BatchInputs inputs;
        long cursor;
        boolean seedFinished;
        boolean seedInsufficient;
        boolean exhausted;
        // Only outcomes acknowledged by the scheduler may enter a checkpoint's
        // processed set. Other workers can be between result commit and AOI update.
        final Set<Long> committed = new HashSet<>();
        final Map<Long, Blocked> blocked = new LinkedHashMap<>();
        final Map<Long, Selection> outstanding = new LinkedHashMap<>();
        boolean groupOpen;
        boolean preparing;
        boolean reconciliationRequired;

        ActiveBatch(InSAR4SMDataBatch batch, String batchAoiFile) {
            this.batch = batch;
            this.batchAoiFile = batchAoiFile;
        }
    }

    public Optional<Selection> next(UUID jobId, LocalDate targetDate) throws IOException {
        return next(jobId, targetDate, () -> false);
    }

    /**
     * The stop callback belongs to the execution service and is never called
     * while holding the scheduler monitor. Empty means no selection, or a stop
     * request; the caller must check its job status before finalizing the job.
     */
    public Optional<Selection> next(UUID jobId, LocalDate targetDate,
                                    BooleanSupplier stopRequested) throws IOException {
        Objects.requireNonNull(jobId);
        Objects.requireNonNull(targetDate);
        Objects.requireNonNull(stopRequested);

        while (true) {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedIOException("Scheduling interrupted.");
            }
            if (stopRequested.getAsBoolean()) return Optional.empty();
            long waitNanos;
            synchronized (this) {
                ActiveBatch state = active.get(jobId);
                if (state == null) {
                    var persisted = repository.findOpenBatch(jobId);
                    if (persisted.isPresent()) {
                        state = restore(persisted.get());
                        active.put(jobId, state);
                    }
                }
                if (state != null) {
                    requireReconciled(state);
                    if (state.groupOpen) {
                        throw new IllegalStateException("Previous AOI group has not been drained.");
                    }
                    if (!state.outstanding.isEmpty()) {
                        if (state.outstanding.size() != 1) {
                            throw new IllegalStateException("Outstanding AOI group requires reconciliation.");
                        }
                        var selected = state.outstanding.values().iterator().next();
                        var current = requireAoi(jobId, selected.aoi().aoiId());
                        if (!pending(current)) {
                            throw new IllegalStateException("Outstanding AOI requires reconciliation.");
                        }
                        saveCheckpoint(state);
                        return Optional.of(selected);
                    }
                    if (!state.blocked.isEmpty()) {
                        var blocked = state.blocked.values().iterator().next();
                        var current = requireAoi(jobId, blocked.aoiId());
                        if (!pending(current)) {
                            throw retained(state, blocked.outcome(),
                                    "Batch retained; retry or resume the blocked AOI first.");
                        }
                        if (!blocked.seed() && (state.inputs == null || !state.batch.isReady())) {
                            throw retained(state, blocked.outcome(),
                                    "Retained batch inputs require reconciliation.");
                        }
                        return Optional.of(select(state, current, blocked.seed()));
                    }
                    if (!state.seedFinished) {
                        var seed = requireAoi(jobId, state.batch.getInitialAoiId());
                        if (!pending(seed)) {
                            throw retained(state, PipelineOutcome.FAILED,
                                    "Unfinished seed requires retry or reconciliation.");
                        }
                        return Optional.of(select(state, seed, true));
                    }
                    if (state.batch.isReady() && state.inputs != null) {
                        var candidate = nextCandidate(jobId, targetDate, state);
                        if (candidate.isPresent()) return candidate;
                    }
                    if (state.seedInsufficient) {
                        // A seed without a committed result cannot authorize automatic
                        // cleanup. Try compatible local AOIs first, then retain it.
                        if (repository.next(jobId).isEmpty()) return Optional.empty();
                        throw retained(state, PipelineOutcome.INSUFFICIENT_DATA,
                                "Seed has insufficient data; batch retained before opening another batch.");
                    }
                    repository.nextOutsideBatch(jobId, state.batch.getBatchId())
                            .ifPresent(aoi -> preferredSeeds.put(jobId, aoi.aoiId()));
                    closeBatch(jobId, state);
                    // Recheck pause/cancel outside the monitor before selecting a seed.
                    continue;
                }

                Long preferred = preferredSeeds.get(jobId);
                Optional<InSAR4SMAOIExecution> seed = preferred == null ? Optional.empty()
                        : repository.findAoi(jobId, preferred).filter(InSAR4SMAOISchedulingService::pending);
                if (seed.isEmpty()) seed = repository.next(jobId);
                if (seed.isEmpty()) {
                    preferredSeeds.remove(jobId);
                    return Optional.empty();
                }
                waitNanos = remainingInterval();
                if (waitNanos == 0) {
                    var aoi = seed.get();
                    LocalDate date = aoi.targetDate() == null ? targetDate : aoi.targetDate();
                    var batch = new InSAR4SMDataBatch(jobId, aoi.aoiId(), aoi.aoiCode(), date);
                    String footprint = repository.createBatchFootprint(aoi.aoiId(), expansionMeters);
                    repository.createBatch(batch.getBatchId(), jobId, aoi.aoiId(), date, footprint);
                    state = new ActiveBatch(batch, writeFootprint(batch));
                    active.put(jobId, state);
                    preferredSeeds.remove(jobId);
                    return Optional.of(select(state, aoi, true));
                }
            }

            // Do not hold the scheduler monitor during the configurable interval.
            try {
                TimeUnit.NANOSECONDS.sleep(Math.min(waitNanos, TimeUnit.MILLISECONDS.toNanos(200)));
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                var interrupted = new InterruptedIOException("Scheduling interval interrupted.");
                interrupted.initCause(exception);
                throw interrupted;
            }
        }
    }

    /** Reserve only a seed outside the current footprint. The coordinator must
     * finish screening current candidates before calling this method. */
    public synchronized Optional<Selection> reservePredictive(UUID jobId) throws IOException {
        ActiveBatch current = active.get(jobId);
        if (current == null || !current.seedFinished || !current.batch.isReady()
                || current.seedInsufficient || !current.blocked.isEmpty()
                || predictive.containsKey(jobId)) return Optional.empty();
        requireReconciled(current);
        if (repository.findOpenBatches(jobId).size() != 1) return Optional.empty();
        var candidate = repository.nextOutsideBatch(jobId, current.batch.getBatchId());
        if (candidate.isEmpty()) return Optional.empty();
        var aoi = candidate.orElseThrow();
        if (current.outstanding.containsKey(aoi.aoiId()) || current.attempted.contains(aoi.aoiId()))
            return Optional.empty();
        LocalDate date = aoi.targetDate() == null ? current.batch.getTargetDate() : aoi.targetDate();
        var batch = new InSAR4SMDataBatch(jobId, aoi.aoiId(), aoi.aoiCode(), date);
        repository.createPredictiveBatch(batch.getBatchId(), jobId, aoi.aoiId(), date,
                repository.createBatchFootprint(aoi.aoiId(), expansionMeters));
        var state = new ActiveBatch(batch, writeFootprint(batch));
        predictive.put(jobId, state);
        var selection = select(state, aoi, true);
        state.preparing = true;
        return Optional.of(selection);
    }

    /** Call only after the predictive task has stopped using its files. Preparation
     * is not a committed AOI result. Failed preparation is retained for seed retry. */
    public synchronized void recordPredictivePreparation(Selection selection, BatchExecution execution) {
        var state = predictive.get(selection.batch().getJobId());
        if (state == null || !state.preparing || state.batch != selection.batch()
                || state.outstanding.get(selection.aoi().aoiId()) != selection)
            throw new IllegalStateException("Predictive reservation mismatch.");
        var inputs = execution.inputs();
        if (inputs != null && !inputs.batchId().equals(state.batch.getBatchId()))
            throw new IllegalArgumentException("Predictive inputs mismatch.");
        if (execution.outcome() == PipelineOutcome.COMPLETED) {
            if (inputs == null || !state.batch.isReady())
                throw new IllegalStateException("Predictive preparation not confirmed.");
            state.inputs = inputs;
        } else {
            state.inputs = null;
        }
        state.outstanding.clear();
        state.preparing = false;
        try {
            saveCheckpoint(state);
            repository.updateBatchStatus(state.batch.getJobId(), state.batch.getBatchId(), state.batch.getStatus());
        } catch (RuntimeException ex) {
            state.reconciliationRequired = true;
            throw ex;
        }
    }

    /**
     * Reserve at most limit AOIs from one batch for a single job coordinator.
     * Until the seed has established reusable inputs, the group contains only
     * that seed. Candidates still require full coverage and dry-data validation
     * by the scientific pipeline; a spatial intersection is not sufficient.
     *
     * Exactly one coordinator per job may call next/nextGroup. The caller must
     * drain all submitted tasks and record every outcome before requesting a
     * further group. Return tasks that were never submitted via
     * releaseUnstartedSelections, including on pause or cancellation.
     */
    public List<Selection> nextGroup(UUID jobId, LocalDate targetDate, int limit,
                                     BooleanSupplier stopRequested) throws IOException {
        if (limit < 1) throw new IllegalArgumentException("Invalid AOI worker limit.");
        var first = next(jobId, targetDate, stopRequested);
        if (first.isEmpty()) return List.of();

        // Never invoke a job callback under the scheduler monitor.
        boolean stop = stopRequested.getAsBoolean();
        synchronized (this) {
            var selection = first.orElseThrow();
            var state = active.get(jobId);
            if (state == null || state.groupOpen
                    || state.outstanding.get(selection.aoi().aoiId()) != selection) {
                throw new IllegalStateException("AOI group reservation is no longer active.");
            }
            requireReconciled(state);
            state.groupOpen = true;
            var group = new ArrayList<Selection>();
            group.add(selection);
            if (stop || selection.seed() || !state.seedFinished
                    || !state.batch.isReady() || state.inputs == null) {
                return List.copyOf(group);
            }
            // Existing blocked AOIs must be retried in this same batch. Do not
            // reserve unrelated candidates while an unqueued failure remains.
            for (var blocked : state.blocked.values()) {
                if (state.outstanding.containsKey(blocked.aoiId())) continue;
                if (!pending(requireAoi(jobId, blocked.aoiId()))) return List.copyOf(group);
            }
            for (var blocked : state.blocked.values()) {
                if (group.size() >= limit) break;
                if (state.outstanding.containsKey(blocked.aoiId())) continue;
                var current = requireAoi(jobId, blocked.aoiId());
                if (blocked.seed() || !pending(current)) break;
                group.add(select(state, current, false));
            }
            while (group.size() < limit) {
                var candidate = nextCandidate(jobId, targetDate, state);
                if (candidate.isEmpty()) break;
                group.add(candidate.orElseThrow());
            }
            return List.copyOf(group);
        }
    }

    /**
     * Called only with reservations that the parallel manager confirms were
     * never submitted to a worker. A running task must report an outcome instead.
     * The caller must first drain submitted workers. Reset paging so released
     * candidates cannot disappear behind the previous cursor.
     */
    public synchronized void releaseUnstartedSelections(List<Selection> selections) {
        Objects.requireNonNull(selections);
        if (selections.isEmpty()) return;
        var first = Objects.requireNonNull(selections.getFirst());
        var state = active.get(first.batch().getJobId());
        if (state == null || !state.groupOpen) {
            throw new IllegalStateException("No active AOI group.");
        }
        requireReconciled(state);
        var ids = new HashSet<Long>();
        for (Selection selection : selections) {
            Objects.requireNonNull(selection);
            long id = selection.aoi().aoiId();
            if (selection.batch() != state.batch || !ids.add(id)
                    || state.outstanding.get(id) != selection
                    || state.batch.isProcessed(id)
                    || !pending(requireAoi(state.batch.getJobId(), id))) {
                throw new IllegalStateException("Only unstarted pending reservations may be released.");
            }
        }
        for (long id : ids) state.outstanding.remove(id);
        state.candidates.clear();
        state.cursor = 0;
        state.exhausted = false;
        saveCheckpoint(state);
        if (state.outstanding.isEmpty()) state.groupOpen = false;
    }

    private void requireReconciled(ActiveBatch state) {
        if (state.reconciliationRequired) {
            throw retained(state, PipelineOutcome.FAILED,
                    "Batch checkpoint requires reconciliation; files retained.");
        }
    }

    private long remainingInterval() {
        if (lastCleanupNanos == null || intervalNanos == 0) return 0;
        long elapsed = System.nanoTime() - lastCleanupNanos;
        return elapsed >= intervalNanos ? 0 : intervalNanos - Math.max(0, elapsed);
    }

    private Optional<Selection> nextCandidate(UUID jobId, LocalDate targetDate, ActiveBatch state) {
        while (true) {
            if (state.candidates.isEmpty() && !state.exhausted) {
                var page = repository.findBatchCandidates(jobId, state.batch.getBatchId(), state.cursor, PAGE_SIZE);
                state.candidates.addAll(page);
                if (!page.isEmpty()) state.cursor = page.getLast().sequenceNumber();
                state.exhausted = page.size() < PAGE_SIZE;
            }
            var candidate = state.candidates.pollFirst();
            if (candidate == null) return Optional.empty();
            if (state.attempted.contains(candidate.aoiId())
                    || state.outstanding.containsKey(candidate.aoiId())
                    || state.blocked.containsKey(candidate.aoiId())) continue;
            var current = repository.findAoi(jobId, candidate.aoiId());
            if (current.isEmpty() || !pending(current.get())) continue;
            var aoi = current.get();
            LocalDate date = aoi.targetDate() == null ? targetDate : aoi.targetDate();
            if (!date.equals(state.batch.getTargetDate())) continue;
            // The repository selects only requested AOIs intersecting the footprint.
            // The pipeline still verifies complete dataset coverage and dry sufficiency.
            return Optional.of(select(state, aoi, false));
        }
    }

    private Selection select(ActiveBatch state, InSAR4SMAOIExecution aoi, boolean seed) {
        requireReconciled(state);
        long id = aoi.aoiId();
        if (state.attempted.contains(id) || state.outstanding.containsKey(id)) {
            throw new IllegalStateException("AOI is already reserved or attempted in this batch.");
        }
        if (seed && (!state.outstanding.isEmpty() || state.seedFinished)) {
            throw new IllegalStateException("Seed must run exclusively before the batch is ready.");
        }
        if (!seed && (!state.seedFinished || state.inputs == null || !state.batch.isReady())) {
            throw new IllegalStateException("Reusable batch inputs are not ready.");
        }
        var selection = new Selection(aoi, state.batch, seed, state.batchAoiFile, state.inputs);
        state.outstanding.put(id, selection);
        // Persist each reservation before a worker can acquire/process.
        saveCheckpoint(state);
        return selection;
    }

    public synchronized void recordOutcome(Selection selection, BatchExecution execution) {
        Objects.requireNonNull(selection);
        Objects.requireNonNull(execution);
        ActiveBatch state = active.get(selection.batch().getJobId());
        if (state == null || state.outstanding.get(selection.aoi().aoiId()) != selection) {
            throw new IllegalStateException("Selection is not active.");
        }
        requireReconciled(state);
        PipelineOutcome outcome = Objects.requireNonNull(execution.outcome());
        BatchInputs inputs = execution.inputs();
        if (inputs != null && !inputs.batchId().equals(state.batch.getBatchId())) {
            throw new IllegalArgumentException("Batch inputs mismatch.");
        }
        long aoiId = selection.aoi().aoiId();
        if (outcome == PipelineOutcome.COMPLETED
                && (!state.batch.isProcessed(aoiId) || !state.batch.isReady() || inputs == null
                || requireAoi(state.batch.getJobId(), aoiId).status() != InSAR4SMExecutionStatus.COMPLETED)) {
            throw new IllegalStateException("AOI completion not confirmed by the scientific pipeline.");
        }
        if (selection.seed()) {
            state.inputs = inputs;
        } else if (inputs != null && !inputs.equals(state.inputs)) {
            throw new IllegalArgumentException("A local worker must not replace shared batch inputs.");
        }

        switch (outcome) {
            case FAILED, CREDENTIALS_REQUIRED, CANCELLED -> {
                // Preserve both the acquisition files and the blocked AOI, even
                // when coverage has not yet been assessed.
                state.blocked.put(aoiId, new Blocked(aoiId, selection.seed(), outcome));
            }
            case COMPLETED, INSUFFICIENT_DATA -> {
                state.blocked.remove(aoiId);
                state.attempted.add(aoiId);
                if (outcome == PipelineOutcome.COMPLETED) state.committed.add(aoiId);
                state.batch.removeCandidate(aoiId);
                if (selection.seed()) {
                    state.seedFinished = true;
                    state.seedInsufficient = outcome == PipelineOutcome.INSUFFICIENT_DATA;
                }
            }
        }
        // Persist scheduler inputs before advertising the new batch status.
        // On I/O failure the job must stop rather than clean or start another batch.
        state.outstanding.remove(aoiId);
        try {
            saveCheckpoint(state);
            repository.updateBatchStatus(state.batch.getJobId(), state.batch.getBatchId(), state.batch.getStatus());
        } catch (RuntimeException exception) {
            // Fail closed after a checkpoint/DB publication error. A restart
            // must reconcile durable state; never make cleanup eligible in RAM.
            state.reconciliationRequired = true;
            throw exception;
        }
        if (state.outstanding.isEmpty()) state.groupOpen = false;
    }

    public boolean shouldDefer(Selection selection, PipelineOutcome outcome) {
        return !selection.seed() && outcome == PipelineOutcome.INSUFFICIENT_DATA;
    }

    public synchronized boolean hasActiveBatch(UUID jobId) {
        return active.containsKey(jobId) || repository.findOpenBatch(jobId).isPresent();
    }

    /** Existing cancellation and finalization callers may call this method.
     * Unfinished or retained batches are deliberately not discarded.
     */
    public synchronized void finishJob(UUID jobId) {
        ActiveBatch state = active.get(jobId);
        if (state != null && canClose(state)) closeBatch(jobId, state);
        preferredSeeds.remove(jobId);
    }

    private boolean canClose(ActiveBatch state) {
        var status = state.batch.getStatus();
        return !state.reconciliationRequired && !state.groupOpen
                && state.outstanding.isEmpty() && state.blocked.isEmpty() && state.seedFinished
                && !state.seedInsufficient && state.exhausted && state.candidates.isEmpty()
                && state.committed.contains(state.batch.getInitialAoiId())
                && state.committed.equals(state.batch.getProcessedAoiIds())
                && !state.batch.hasPendingCoveredAois() && !state.batch.hasActiveAois()
                && (status == InSAR4SMDataBatch.Status.READY
                || status == InSAR4SMDataBatch.Status.PROCESSING
                || status == InSAR4SMDataBatch.Status.CLEANUP_PENDING
                || status == InSAR4SMDataBatch.Status.CLEANED);
    }

    private void closeBatch(UUID jobId, ActiveBatch state) {
        if (!canClose(state)) {
            throw retained(state, PipelineOutcome.FAILED, "Batch is not eligible for automatic cleanup.");
        }
        var successor = predictive.get(jobId);
        if (successor != null) {
            requireReconciled(successor);
            if (successor.preparing || successor.batch.hasActiveAois())
                throw new IllegalStateException("Predictive preparation must drain before promotion.");
        }
        UUID id = state.batch.getBatchId();
        if (!state.batch.isCleaned()) {
            if (state.batch.getStatus() != InSAR4SMDataBatch.Status.CLEANUP_PENDING) {
                saveCheckpoint(state);
                state.batch.markCleanupPending();
            }
            repository.updateBatchStatus(jobId, id, InSAR4SMDataBatch.Status.CLEANUP_PENDING);
            cleanup.cleanupBatch(state.batch);
        }
        repository.updateBatchStatus(jobId, id, InSAR4SMDataBatch.Status.CLEANED);
        active.remove(jobId, state);
        if (successor != null) {
            predictive.remove(jobId, successor);
            active.put(jobId, successor);
        }
        lastCleanupNanos = System.nanoTime();
    }

    private RetainedBatchException retained(ActiveBatch state, PipelineOutcome outcome, String message) {
        return new RetainedBatchException(state.batch.getBatchId(), outcome, message);
    }

    private InSAR4SMAOIExecution requireAoi(UUID jobId, long aoiId) {
        return repository.findAoi(jobId, aoiId)
                .orElseThrow(() -> new IllegalStateException("Batch AOI no longer belongs to the job."));
    }

    /**
     * Persist only orchestration metadata, not science results or credentials.
     * Actual files are revalidated by acquisition/coverage on reuse.
     */
    private void saveCheckpoint(ActiveBatch state) {
        var p = new Properties();
        p.setProperty("version", "2");
        p.setProperty("batch", state.batch.getBatchId().toString());
        p.setProperty("job", state.batch.getJobId().toString());
        p.setProperty("target", state.batch.getTargetDate().toString());
        p.setProperty("seed", Long.toString(state.batch.getInitialAoiId()));
        p.setProperty("seedFinished", Boolean.toString(state.seedFinished));
        p.setProperty("seedInsufficient", Boolean.toString(state.seedInsufficient));
        p.setProperty("exhausted", Boolean.toString(state.exhausted && state.candidates.isEmpty()));
        p.setProperty("attempted", encodeIds(state.attempted));
        p.setProperty("processed", encodeIds(state.committed));
        p.setProperty("blocked", encodeIds(state.blocked.keySet()));
        for (Blocked blocked : state.blocked.values()) {
            p.setProperty("blockedOutcome." + blocked.aoiId(), blocked.outcome().name());
        }
        p.setProperty("inFlight", encodeIds(state.outstanding.keySet()));
        if (state.inputs != null && state.batch.isReady()) {
            var in = state.inputs;
            p.setProperty("input.start", in.start().toString());
            p.setProperty("input.end", in.end().toString());
            p.setProperty("input.era5End", in.era5End().toString());
            p.setProperty("input.margin", Integer.toString(in.marginMeters()));
            p.setProperty("input.minimum", Integer.toString(in.minimumTotalAcquisitions()));
            p.setProperty("input.chips", Integer.toString(in.chipFiles().size()));
            for (int i = 0; i < in.chipFiles().size(); i++) {
                p.setProperty("input.chip." + i, in.chipFiles().get(i));
            }
        }
        Path temporary = null;
        try {
            Path file = batchFile(state.batch, CHECKPOINT);
            temporary = Files.createTempFile(file.getParent(), "scheduler-", ".tmp");
            try (var out = Files.newOutputStream(temporary)) {
                p.store(out, "InSAR4SM batch scheduling checkpoint");
            }
            Files.move(temporary, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException exception) {
            state.reconciliationRequired = true;
            throw new UncheckedIOException("Could not save batch scheduling checkpoint.", exception);
        } catch (RuntimeException exception) {
            state.reconciliationRequired = true;
            throw exception;
        } finally {
            if (temporary != null) {
                try { Files.deleteIfExists(temporary); } catch (IOException ignored) { }
            }
        }
    }

    /**
     * Resume an unfinished seed using the same batch ID, or reconstruct a
     * completed seed's reusable inputs from its checkpoint. Do not infer a
     * committed result or delete files when durable state is inconsistent.
     */
    private ActiveBatch restore(InSAR4SMExecutionRepository.BatchRecord record) throws IOException {
        var seed = requireAoi(record.jobId(), record.seedAoiId());
        var batch = new InSAR4SMDataBatch(record.batchId(), record.jobId(),
                record.seedAoiId(), seed.aoiCode(), record.targetDate());
        var status = InSAR4SMDataBatch.Status.valueOf(record.status());
        Path file = batchFile(batch, CHECKPOINT);
        if (Files.notExists(file, LinkOption.NOFOLLOW_LINKS)) {
            if (!pending(seed) || status == InSAR4SMDataBatch.Status.CLEANUP_PENDING) {
                throw new IllegalStateException("Persisted batch checkpoint requires reconciliation.");
            }
            return new ActiveBatch(batch, writeFootprint(batch));
        }
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Invalid batch checkpoint path.");
        }
        var p = new Properties();
        try (var in = Files.newInputStream(file)) { p.load(in); }
        String version = required(p, "version");
        if ((!version.equals("1") && !version.equals("2"))
                || !record.batchId().toString().equals(p.getProperty("batch"))
                || !record.jobId().toString().equals(p.getProperty("job"))
                || !record.targetDate().toString().equals(p.getProperty("target"))
                || !Long.toString(record.seedAoiId()).equals(p.getProperty("seed"))) {
            throw new IOException("Batch checkpoint does not match the database.");
        }

        // Recreate a missing footprint only for an unfinished seed.
        boolean seedFinished = flag(p, "seedFinished");
        String footprint = seedFinished ? footprintPath(batch) : writeFootprint(batch);
        ActiveBatch state = new ActiveBatch(batch, footprint);
        state.seedFinished = seedFinished;
        state.seedInsufficient = flag(p, "seedInsufficient");
        state.attempted.addAll(decodeIds(required(p, "attempted")));
        Set<Long> processed = decodeIds(required(p, "processed"));
        state.committed.addAll(processed);
        if (state.seedFinished) {
            var expected = state.seedInsufficient ? InSAR4SMExecutionStatus.INSUFFICIENT_DATA
                    : InSAR4SMExecutionStatus.COMPLETED;
            if (seed.status() != expected || !state.attempted.contains(seed.aoiId())
                    || (!state.seedInsufficient && !processed.contains(seed.aoiId()))
                    || (state.seedInsufficient && processed.contains(seed.aoiId()))) {
                throw new IOException("Seed checkpoint is inconsistent with its execution.");
            }
        } else if (!processed.isEmpty() || !state.attempted.isEmpty()) {
            throw new IOException("Unfinished seed checkpoint contains completed work.");
        }
        if (!state.attempted.containsAll(processed)) {
            throw new IOException("Invalid processed AOI checkpoint.");
        }
        for (Long aoiId : state.attempted) requireAoi(record.jobId(), aoiId);

        // Original single-AOI checkpoints (v1) remain resumable.
        boolean legacy = version.equals("1");
        Set<Long> blockedIds = decodeIds(legacy ? p.getProperty("blocked", "") : required(p, "blocked"));
        Set<Long> inFlightIds = decodeIds(legacy ? p.getProperty("inFlight", "") : required(p, "inFlight"));
        for (long aoiId : blockedIds.stream().sorted().toList()) {
            var outcome = PipelineOutcome.valueOf(required(p,
                    legacy ? "blockedOutcome" : "blockedOutcome." + aoiId));
            requireAoi(record.jobId(), aoiId);
            if (state.attempted.contains(aoiId)
                    || (outcome != PipelineOutcome.FAILED && outcome != PipelineOutcome.CANCELLED
                    && outcome != PipelineOutcome.CREDENTIALS_REQUIRED)
                    || (aoiId == seed.aoiId()) == state.seedFinished) {
                throw new IOException("Invalid blocked AOI checkpoint.");
            }
            state.blocked.put(aoiId, new Blocked(aoiId, aoiId == seed.aoiId(), outcome));
        }

        for (long aoiId : inFlightIds.stream().sorted().toList()) {
            var aoi = requireAoi(record.jobId(), aoiId);
            boolean isSeed = aoiId == seed.aoiId();
            if (state.attempted.contains(aoiId) || isSeed == state.seedFinished || !pending(aoi)
                    || (legacy && !state.blocked.isEmpty() && !state.blocked.containsKey(aoiId))) {
                throw new IOException("In-flight AOI requires reconciliation before resuming.");
            }
            // No old worker ownership survives an application restart. The
            // execution service must first recover interrupted DB rows.
            state.blocked.putIfAbsent(aoiId, new Blocked(aoiId, isSeed, PipelineOutcome.CANCELLED));
        }

        if (p.containsKey("input.start")) {
            if (status != InSAR4SMDataBatch.Status.READY
                    && status != InSAR4SMDataBatch.Status.PROCESSING
                    && status != InSAR4SMDataBatch.Status.CLEANUP_PENDING) {
                throw new IOException("Checkpoint input status requires reconciliation.");
            }
            int count = Integer.parseInt(required(p, "input.chips"));
            if (count < 1 || count > p.size()) throw new IOException("Invalid checkpoint chip count.");
            var chips = new ArrayList<String>(count);
            for (int i = 0; i < count; i++) chips.add(required(p, "input.chip." + i));
            state.inputs = new BatchInputs(record.batchId(),
                    Instant.parse(required(p, "input.start")), Instant.parse(required(p, "input.end")),
                    Integer.parseInt(required(p, "input.margin")), Integer.parseInt(required(p, "input.minimum")),
                    chips, Instant.parse(required(p, "input.era5End")));
            batch.markAcquiring();
            batch.setHistoricalPeriod(state.inputs.start(), state.inputs.end());
            batch.setDemAvailable(true);
            batch.setEra5Available(true);
            batch.setSarAvailable(true);
            batch.markReady();
            for (long aoiId : processed) {
                if (requireAoi(record.jobId(), aoiId).status() != InSAR4SMExecutionStatus.COMPLETED) {
                    throw new IOException("Processed AOI has no confirmed completion.");
                }
                batch.markFullyCovered(aoiId);
                batch.markProcessed(aoiId);
            }
            if (status == InSAR4SMDataBatch.Status.PROCESSING) batch.markProcessing();
            if (status == InSAR4SMDataBatch.Status.CLEANUP_PENDING) {
                state.exhausted = flag(p, "exhausted");
                if (!canClose(state)) throw new IOException("Pending cleanup requires reconciliation.");
                batch.markCleanupPending();
            }
        } else if (!processed.isEmpty() || status == InSAR4SMDataBatch.Status.CLEANUP_PENDING) {
            throw new IOException("Missing reusable input checkpoint.");
        }
        // Normal resume re-queries selected AOIs and skips completed/deferred ones.
        // It never relies on a stale in-memory page or cursor.
        return state;
    }

    private static String encodeIds(Set<Long> ids) {
        return ids.stream().sorted().map(String::valueOf).collect(java.util.stream.Collectors.joining(","));
    }

    private static Set<Long> decodeIds(String value) throws IOException {
        Set<Long> ids = new HashSet<>();
        if (value.isEmpty()) return ids;
        for (String token : value.split(",", -1)) {
            long id = Long.parseLong(token);
            if (id <= 0 || !ids.add(id)) throw new IOException("Invalid checkpoint AOI IDs.");
        }
        return ids;
    }

    private static String required(Properties p, String key) throws IOException {
        String value = p.getProperty(key);
        if (value == null) throw new IOException("Missing checkpoint property: " + key);
        return value;
    }

    private static boolean flag(Properties p, String key) throws IOException {
        String value = required(p, key);
        if (!"true".equals(value) && !"false".equals(value)) throw new IOException("Invalid checkpoint flag.");
        return Boolean.parseBoolean(value);
    }

    private String footprintPath(InSAR4SMDataBatch batch) {
        return configuration.getContainerDataDirectory() + "/executions/batches/"
                + batch.getBatchId() + "/batch-aoi.geojson";
    }

    private Path batchFile(InSAR4SMDataBatch batch, String name) throws IOException {
        Path root = Path.of(configuration.getManagementDataDirectory()).toAbsolutePath().normalize();
        if (!Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS)
                || !root.toRealPath().equals(root)) throw new IOException("Invalid shared storage root.");
        Path file = root.resolve("executions/batches").resolve(batch.getBatchId().toString()).resolve(name);
        Path current = root;
        for (Path part : root.relativize(file)) {
            current = current.resolve(part);
            if (Files.isSymbolicLink(current)) throw new IOException("Symbolic batch path.");
        }
        return file;
    }

    private String writeFootprint(InSAR4SMDataBatch batch) throws IOException {
        Path file = batchFile(batch, "batch-aoi.geojson");
        Files.createDirectories(file.getParent());
        String geometry = repository.batchFootprintGeoJson(batch.getJobId(), batch.getBatchId());
        String content = "{\"type\":\"FeatureCollection\",\"features\":[{\"type\":\"Feature\",\"properties\":{},\"geometry\":" + geometry + "}]}";
        if (Files.exists(file, LinkOption.NOFOLLOW_LINKS)) {
            if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)
                    || !Files.readString(file).equals(content)) {
                throw new IOException("Persisted batch footprint does not match the database.");
            }
        } else {
            Files.writeString(file, content, StandardOpenOption.CREATE_NEW);
        }
        return footprintPath(batch);
    }

    private static boolean pending(InSAR4SMAOIExecution aoi) {
        return switch (aoi.status()) {
            case QUEUED, INTERRUPTED, CREDENTIALS_REQUIRED -> true;
            default -> false;
        };
    }
}
