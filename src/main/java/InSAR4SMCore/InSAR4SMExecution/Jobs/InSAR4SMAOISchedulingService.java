package InSAR4SMCore.InSAR4SMExecution.Jobs;

import InSAR4SMCore.InSAR4SMExecution.Acquisition.InSAR4SMDataBatch;
import InSAR4SMCore.InSAR4SMExecution.Acquisition.InSAR4SMDataBatchService.BatchInputs;
import InSAR4SMCore.InSAR4SMExecution.Acquisition.InSAR4SMDataCleanupService;
import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMContainerConfiguration;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMAOIExecution.Stage;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMExecutionService.PipelineOutcome;
import InSAR4SMCore.InSAR4SMExecution.Processing.InSAR4SMScientificPipeline.BatchExecution;
import InSAR4SMCore.InSAR4SMExecution.Processing.InSAR4SMScientificPipeline.BatchPreparation;
import InSAR4SMCore.InSAR4SMExecution.Processing.InSAR4SMScientificPipeline.PreparedAoi;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.nio.file.*;
import java.time.Instant;
import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

@Service
public class InSAR4SMAOISchedulingService {
    private static final int PAGE_SIZE = 256;
    private static final String CHECKPOINT = "scheduler.properties";
    private static final System.Logger LOG = System.getLogger(InSAR4SMAOISchedulingService.class.getName());

    private final InSAR4SMExecutionRepository repository;
    private final InSAR4SMContainerConfiguration configuration;
    private final InSAR4SMDataCleanupService cleanup;
    private final double expansionMeters;
    private final long intervalNanos;
    private final Map<UUID, ActiveBatch> active = new HashMap<>();
    private final Map<UUID, ActiveBatch> predictive = new HashMap<>();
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
        if (!Double.isFinite(expansionMeters) || expansionMeters < 0)
            throw new IllegalArgumentException("Invalid batch expansion.");
        if (intervalSeconds < 0 || intervalSeconds > Long.MAX_VALUE / 1_000_000_000L)
            throw new IllegalArgumentException("Invalid batch interval.");
        this.expansionMeters = expansionMeters;
        this.intervalNanos = TimeUnit.SECONDS.toNanos(intervalSeconds);
    }

    /** seed=true requests online acquisition; every processing selection has a prepared ticket. */
    public record Selection(InSAR4SMAOIExecution aoi, InSAR4SMDataBatch batch,
                            boolean seed, String batchAoiFile, BatchInputs inputs,
                            PreparedAoi prepared) {
        public Selection(InSAR4SMAOIExecution aoi, InSAR4SMDataBatch batch,
                         boolean seed, String batchAoiFile, BatchInputs inputs) {
            this(aoi, batch, seed, batchAoiFile, inputs, null);
        }
    }

    @FunctionalInterface
    public interface PreparationTask {
        /** Prepare online seed or reserved local AOI, without processing/persisting results. */
        BatchPreparation prepare(Selection selection) throws Exception;
    }

    public record PreparationResult(PipelineOutcome outcome, BatchInputs inputs,
                                    boolean assignmentsComplete, int eligibleCount) {}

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

    private static final class ActiveBatch {
        final InSAR4SMDataBatch batch;
        final String batchAoiFile;
        final int batchNumber;
        BatchInputs inputs;
        boolean assignmentsComplete;
        boolean seedScreened;
        boolean preparing;
        boolean preparationRunning;
        boolean groupOpen;
        boolean reconciliationRequired;
        Selection preparationReservation;
        final Set<Long> members = new LinkedHashSet<>();
        final Set<Long> attempted = new LinkedHashSet<>();
        final Set<Long> committed = new LinkedHashSet<>();
        final Map<Long, PipelineOutcome> blocked = new LinkedHashMap<>();
        final Map<Long, PreparedAoi> prepared = new LinkedHashMap<>();
        final Map<Long, Selection> outstanding = new LinkedHashMap<>();

        ActiveBatch(InSAR4SMDataBatch batch, String batchAoiFile, int batchNumber) {
            this.batch = batch;
            this.batchAoiFile = batchAoiFile;
            this.batchNumber = batchNumber;
        }
    }

    /** Reserve acquisition/classification (or local reconstruction on resume).
     * No callback or scientific operation is performed under the scheduler monitor.
     * Empty means no preparation is needed, NOT necessarily no processing remains.
     */
    public Optional<Selection> reserveCurrentPreparation(UUID jobId, LocalDate targetDate,
                                                          BooleanSupplier stopRequested) throws IOException {
        Objects.requireNonNull(jobId);
        Objects.requireNonNull(targetDate);
        Objects.requireNonNull(stopRequested);
        while (true) {
            if (Thread.currentThread().isInterrupted()) throw new InterruptedIOException("Scheduling interrupted.");
            if (stopRequested.getAsBoolean()) return Optional.empty();
            long waitNanos;
            synchronized (this) {
                loadOpenBatches(jobId);
                ActiveBatch state = active.get(jobId);
                if (state != null) {
                    requireReconciled(state);
                    if (state.preparing || state.groupOpen || !state.outstanding.isEmpty())
                        throw new IllegalStateException("Current batch work must drain before preparation.");
                    checkBlocked(state);
                    return needsPreparation(state) ? Optional.of(reservePreparation(state)) : Optional.empty();
                }
                var seed = repository.nextUnassignedAoi(jobId);
                if (seed.isEmpty()) {
                    if (repository.next(jobId).isPresent())
                        throw new IllegalStateException("Unfinished assigned AOIs require batch reconciliation.");
                    return Optional.empty();
                }
                waitNanos = remainingInterval();
                if (waitNanos == 0) {
                    state = createBatch(jobId, targetDate, seed.orElseThrow(), false);
                    active.put(jobId, state);
                    return Optional.of(reservePreparation(state));
                }
            }
            try {
                TimeUnit.NANOSECONDS.sleep(Math.min(waitNanos, TimeUnit.MILLISECONDS.toNanos(200)));
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException("Scheduling interval interrupted.");
            }
        }
    }

    /** Only after current membership is committed may a second batch be reserved. */
    public synchronized Optional<Selection> reservePredictive(UUID jobId) throws IOException {
        ActiveBatch current = active.get(Objects.requireNonNull(jobId));
        if (current == null || current.preparing || !current.assignmentsComplete
                || !current.batch.isReady() || !current.blocked.isEmpty()) return Optional.empty();
        requireReconciled(current);
        ActiveBatch successor = predictive.get(jobId);
        if (successor != null) {
            requireReconciled(successor);
            if (successor.preparing) return Optional.empty();
            checkBlocked(successor);
            return needsPreparation(successor) ? Optional.of(reservePreparation(successor)) : Optional.empty();
        }
        if (repository.findOpenBatches(jobId).size() != 1) return Optional.empty();
        // Spatial intersection is NOT a membership decision. A rejected AOI inside
        // the prior footprint is just as eligible to be the next seed as an outside AOI.
        var candidate = repository.nextUnassignedAoi(jobId);
        if (candidate.isEmpty()) return Optional.empty();
        successor = createBatch(jobId, current.batch.getTargetDate(), candidate.orElseThrow(), true);
        predictive.put(jobId, successor);
        return Optional.of(reservePreparation(successor));
    }

    private ActiveBatch createBatch(UUID jobId, LocalDate targetDate, InSAR4SMAOIExecution seed,
                                    boolean predictiveBatch) throws IOException {
        LocalDate date = seed.targetDate() == null ? targetDate : seed.targetDate();
        var batch = new InSAR4SMDataBatch(jobId, seed.aoiId(), seed.aoiCode(), date);
        String footprint = repository.createBatchFootprint(seed.aoiId(), expansionMeters);
        var record = predictiveBatch
                ? repository.createPredictiveBatch(batch.getBatchId(), jobId, seed.aoiId(), date, footprint)
                : repository.createBatch(batch.getBatchId(), jobId, seed.aoiId(), date, footprint);
        return new ActiveBatch(batch, writeFootprint(batch), record.batchNumber());
    }

    private Selection reservePreparation(ActiveBatch state) {
        requireReconciled(state);
        if (state.preparing || state.groupOpen || state.batch.hasActiveAois())
            throw new IllegalStateException("Batch is already in use.");
        var seed = requireAoi(state.batch.getJobId(), state.batch.getInitialAoiId());
        var reservation = new Selection(seed, state.batch, !state.assignmentsComplete && !state.seedScreened && pending(seed),
                state.batchAoiFile, state.inputs);
        state.preparing = true;
        state.preparationReservation = reservation;
        saveCheckpoint(state);
        return reservation;
    }

    private ActiveBatch preparationState(Selection selection) {
        UUID jobId = selection.batch().getJobId();
        ActiveBatch state = active.get(jobId);
        if (state == null || state.batch != selection.batch()) state = predictive.get(jobId);
        if (state == null || state.batch != selection.batch()
                || !state.preparing || state.preparationReservation != selection)
            throw new IllegalStateException("Invalid batch preparation reservation.");
        requireReconciled(state);
        return state;
    }

    /** Return a reservation if the acquisition task was never submitted. */
    public synchronized void releaseUnstartedPreparation(Selection reservation) {
        ActiveBatch state = preparationState(Objects.requireNonNull(reservation));
        if (state.preparationRunning) throw new IllegalStateException("Preparation already started.");
        state.preparing = false;
        state.preparationReservation = null;
        saveCheckpoint(state);
    }

    /**
     * Run on the single acquisition worker (or the only worker in serial mode).
     * Acquire/extend the seed, evaluate every candidate, and publish membership
     * only once the entire classification has completed. No scientific processing
     * is dispatched by this method. Local resume reconstructs tickets, not downloads.
     */
    public PreparationResult prepareBatch(Selection reservation, PreparationTask task,
                                           BooleanSupplier stopRequested) throws Exception {
        Objects.requireNonNull(reservation);
        Objects.requireNonNull(task);
        Objects.requireNonNull(stopRequested);
        final ActiveBatch state;
        synchronized (this) {
            state = preparationState(reservation);
            if (state.preparationRunning) throw new IllegalStateException("Preparation already started.");
            state.preparationRunning = true;
        }
        UUID jobId = state.batch.getJobId();
        try {
            if (stopped(stopRequested)) return preparationResult(state, PipelineOutcome.CANCELLED);
            if (state.assignmentsComplete) {
                // In-memory tickets are deliberately not persisted. Rebuild only
                // pending assigned AOIs using the exact retained batch inputs.
                for (var aoi : pendingMembers(state)) {
                    if (stopped(stopRequested)) return preparationResult(state, PipelineOutcome.CANCELLED);
                    if (state.prepared.containsKey(aoi.aoiId())) continue;
                    PipelineOutcome outcome = prepareOne(state, aoi, false, task, stopRequested, true);
                    if (outcome != PipelineOutcome.COMPLETED) return preparationResult(state, outcome);
                }
                return preparationResult(state, PipelineOutcome.COMPLETED);
            }

            // A partial screen never constitutes a batch. Revalidate candidates
            // on resume; a new historical window may invalidate old tickets.
            for (long id : List.copyOf(state.prepared.keySet())) state.batch.removeCandidate(id);
            state.prepared.clear();
            state.members.clear();
            var seed = requireAoi(jobId, state.batch.getInitialAoiId());
            if (pending(seed)) {
                PipelineOutcome outcome = prepareOne(state, seed, !state.seedScreened, task, stopRequested, false);
                if (outcome != PipelineOutcome.COMPLETED && outcome != PipelineOutcome.INSUFFICIENT_DATA)
                    return preparationResult(state, outcome);
            } else if (seed.status() != InSAR4SMExecutionStatus.COMPLETED
                    && seed.status() != InSAR4SMExecutionStatus.INSUFFICIENT_DATA) {
                throw retained(state, PipelineOutcome.FAILED, "Batch seed requires retry or reconciliation.");
            }
            if (state.inputs == null || !state.batch.isReady()) {
                return preparationResult(state, PipelineOutcome.INSUFFICIENT_DATA);
            }

            long after = 0;
            while (true) {
                if (stopped(stopRequested)) return preparationResult(state, PipelineOutcome.CANCELLED);
                var page = repository.findBatchCandidates(jobId, state.batch.getBatchId(), after, PAGE_SIZE);
                if (page.isEmpty()) break;
                long last = page.getLast().sequenceNumber();
                if (last <= after) throw new IllegalStateException("Batch candidate cursor did not advance.");
                for (var candidate : page) {
                    if (stopped(stopRequested)) return preparationResult(state, PipelineOutcome.CANCELLED);
                    if (candidate.aoiId() == seed.aoiId() || state.prepared.containsKey(candidate.aoiId())) continue;
                    var current = requireAoi(jobId, candidate.aoiId());
                    if (!pending(current)) continue;
                    // A candidate rejected in this batch remains unassigned and
                    // queued so the acquisition worker can select it as a new seed.
                    PipelineOutcome outcome = prepareOne(state, current, false, task, stopRequested, false);
                    if (outcome != PipelineOutcome.COMPLETED && outcome != PipelineOutcome.INSUFFICIENT_DATA)
                        return preparationResult(state, outcome);
                }
                after = last;
                if (page.size() < PAGE_SIZE) break;
            }
            if (stopped(stopRequested)) return preparationResult(state, PipelineOutcome.CANCELLED);

            synchronized (this) {
                requireReconciled(state);
                // Write the proposed set first. If interrupted after the SQL
                // commit, the database flag and member numbers reconcile it.
                state.members.addAll(state.prepared.keySet());
                saveCheckpoint(state);
                try {
                    repository.assignBatchAois(jobId, state.batch.getBatchId(), state.members);
                    state.assignmentsComplete = true;
                    saveCheckpoint(state);
                } catch (RuntimeException ex) {
                    state.reconciliationRequired = true;
                    throw ex;
                }
            }
            return preparationResult(state, PipelineOutcome.COMPLETED);
        } catch (Exception ex) {
            synchronized (this) { state.reconciliationRequired = true; }
            throw ex;
        } finally {
            synchronized (this) {
                state.preparationRunning = false;
                state.preparing = false;
                state.preparationReservation = null;
                if (!state.reconciliationRequired) publishState(state);
            }
        }
    }

    private PreparationResult preparationResult(ActiveBatch state, PipelineOutcome outcome) {
        return new PreparationResult(outcome, state.inputs, state.assignmentsComplete, state.prepared.size());
    }

    private PipelineOutcome prepareOne(ActiveBatch state, InSAR4SMAOIExecution aoi, boolean online,
                                       PreparationTask task, BooleanSupplier stop, boolean finalized) throws Exception {
        UUID jobId = state.batch.getJobId();
        long id = aoi.aoiId();
        LocalDate target = state.batch.getTargetDate();
        if (stopped(stop)) return PipelineOutcome.CANCELLED;
        boolean leased = false;
        BatchPreparation result;
        try {
            if (!online) {
                if (!state.batch.tryAcquireAoi(id)) throw new IllegalStateException("Local AOI lease unavailable.");
                leased = true;
            }
            repository.stage(jobId, id, InSAR4SMExecutionStatus.RUNNING,
                    online ? Stage.BATCH_PREPARATION : Stage.COVERAGE_CHECK, target, null);
            result = Objects.requireNonNull(task.prepare(new Selection(aoi, state.batch, online,
                    state.batchAoiFile, state.inputs)), "Missing preparation outcome.");
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            result = new BatchPreparation(PipelineOutcome.CANCELLED, state.inputs);
        } catch (Exception ex) {
            LOG.log(System.Logger.Level.WARNING, "AOI preparation failed for {0}: {1}",
                    aoi.aoiCode(), ex.getClass().getSimpleName());
            result = new BatchPreparation(stopped(stop) ? PipelineOutcome.CANCELLED : PipelineOutcome.FAILED, state.inputs);
        } finally {
            if (leased) state.batch.releaseAoi(id);
        }

        if (result.inputs() != null && state.batch.isReady()) {
            if (!result.inputs().batchId().equals(state.batch.getBatchId())
                    || !online && !result.inputs().equals(state.inputs)) {
                state.reconciliationRequired = true;
                throw new IllegalStateException("Incompatible prepared batch inputs.");
            }
            state.inputs = result.inputs();
        } else if (online) {
            state.inputs = null;
        }
        PipelineOutcome outcome = Objects.requireNonNull(result.outcome());
        if (stopped(stop)) outcome = PipelineOutcome.CANCELLED;
        if (outcome == PipelineOutcome.COMPLETED) {
            PreparedAoi ticket = result.prepared();
            if (!result.eligible() || ticket == null || state.inputs == null
                    || !ticket.inputs().equals(state.inputs)
                    || ticket.aoiId() != id || !ticket.aoiCode().equals(aoi.aoiCode())
                    || !ticket.jobId().equals(jobId) || !ticket.batchId().equals(state.batch.getBatchId())
                    || !ticket.targetDate().equals(target) || !state.batch.isFullyCovered(id)) {
                outcome = PipelineOutcome.FAILED;
            } else {
                state.prepared.put(id, ticket);
                state.blocked.remove(id);
                repository.stage(jobId, id, InSAR4SMExecutionStatus.QUEUED, Stage.READY, target, "Prepared for processing");
            }
        }
        if (outcome != PipelineOutcome.COMPLETED) {
            state.prepared.remove(id);
            state.batch.removeCandidate(id);
            if (finalized && outcome == PipelineOutcome.INSUFFICIENT_DATA) {
                // A persisted assignment must not silently disappear on resume.
                outcome = PipelineOutcome.FAILED;
            }
            switch (outcome) {
                case INSUFFICIENT_DATA -> {
                    state.blocked.remove(id);
                    if (id == state.batch.getInitialAoiId()) {
                        repository.stage(jobId, id, InSAR4SMExecutionStatus.INSUFFICIENT_DATA,
                                Stage.FINISHED, target, "Seed has insufficient data");
                        state.attempted.add(id);
                    } else {
                        repository.stage(jobId, id, InSAR4SMExecutionStatus.QUEUED,
                                Stage.QUEUED, target, "Not eligible for this batch");
                    }
                }
                case CANCELLED -> {
                    state.blocked.put(id, outcome);
                    repository.stage(jobId, id, InSAR4SMExecutionStatus.INTERRUPTED,
                            requireAoi(jobId, id).stage(), target, "Preparation interrupted; data retained");
                }
                case CREDENTIALS_REQUIRED -> {
                    state.blocked.put(id, outcome);
                    repository.stage(jobId, id, InSAR4SMExecutionStatus.CREDENTIALS_REQUIRED,
                            Stage.AUTHENTICATION, target, "Updated credentials required");
                }
                case FAILED -> {
                    state.blocked.put(id, outcome);
                    repository.stage(jobId, id, InSAR4SMExecutionStatus.FAILED, Stage.FINISHED, target,
                            "Preparation failed; batch retained");
                }
                default -> throw new IllegalStateException("Unexpected preparation outcome.");
            }
        }
        if (!finalized && id == state.batch.getInitialAoiId()
                && (outcome == PipelineOutcome.COMPLETED || outcome == PipelineOutcome.INSUFFICIENT_DATA))
            state.seedScreened = true;
        // Ready status must be durable before candidate queries/assignment.
        synchronized (this) { publishState(state); }
        return outcome;
    }

    /** Reserve the complete ready queue for this batch. The parallel manager,
     * not the number of reservations, limits the number of running tasks. */
    public List<Selection> reserveReadyGroup(UUID jobId, BooleanSupplier stopRequested) {
        return reserveReadyGroup(jobId, Integer.MAX_VALUE, stopRequested);
    }

    private List<Selection> reserveReadyGroup(UUID jobId, int limit, BooleanSupplier stopRequested) {
        Objects.requireNonNull(stopRequested);
        if (stopped(stopRequested)) return List.of();
        synchronized (this) {
            ActiveBatch state = active.get(jobId);
            if (state == null) return List.of();
            requireReconciled(state);
            checkBlocked(state);
            if (state.preparing || !state.assignmentsComplete)
                throw new IllegalStateException("Complete batch classification is required before processing.");
            if (state.groupOpen || !state.outstanding.isEmpty())
                throw new IllegalStateException("Previous AOI group must drain first.");
            List<InSAR4SMAOIExecution> pending = pendingMembers(state);
            if (pending.isEmpty()) return List.of();
            if (!state.batch.isReady() || pending.stream().anyMatch(a -> !state.prepared.containsKey(a.aoiId())))
                throw new IllegalStateException("Pending batch members require local preparation.");
            var group = new ArrayList<Selection>();
            for (var aoi : pending) {
                if (group.size() >= limit) break;
                var selection = new Selection(aoi, state.batch, false, state.batchAoiFile,
                        state.inputs, state.prepared.get(aoi.aoiId()));
                state.outstanding.put(aoi.aoiId(), selection);
                group.add(selection);
            }
            state.groupOpen = !group.isEmpty();
            saveCheckpoint(state);
            return List.copyOf(group);
        }
    }

    // Compatibility entry points: never return a seed as a processing task.
    public Optional<Selection> next(UUID jobId, LocalDate targetDate) throws IOException {
        return next(jobId, targetDate, () -> false);
    }
    public Optional<Selection> next(UUID jobId, LocalDate targetDate, BooleanSupplier stop) throws IOException {
        return nextGroup(jobId, targetDate, 1, stop).stream().findFirst();
    }
    public List<Selection> nextGroup(UUID jobId, LocalDate targetDate, int limit,
                                     BooleanSupplier stop) throws IOException {
        if (limit < 1) throw new IllegalArgumentException("Invalid AOI worker limit.");
        synchronized (this) { loadOpenBatches(jobId); }
        return reserveReadyGroup(jobId, limit, stop);
    }

    /** Preparation is recorded by prepareBatch, not by a processing outcome. */
    public synchronized void recordPredictivePreparation(Selection selection, BatchExecution execution) {
        ActiveBatch state = predictive.get(selection.batch().getJobId());
        if (state == null || state.batch != selection.batch() || state.preparing
                || !state.assignmentsComplete)
            throw new IllegalStateException("Predictive batch must be classified through prepareBatch.");
    }

    private List<InSAR4SMAOIExecution> pendingMembers(ActiveBatch state) {
        if (!state.assignmentsComplete) return List.of();
        var result = new ArrayList<InSAR4SMAOIExecution>();
        long after = 0;
        while (true) {
            var page = repository.findBatchPendingAois(state.batch.getJobId(),
                    state.batch.getBatchId(), after, PAGE_SIZE);
            for (var aoi : page) {
                if (!state.members.contains(aoi.aoiId()) || !Objects.equals(aoi.batchNumber(), state.batchNumber))
                    throw retained(state, PipelineOutcome.FAILED, "Batch assignment requires reconciliation.");
                result.add(aoi);
            }
            if (page.size() < PAGE_SIZE) return List.copyOf(result);
            long last = page.getLast().sequenceNumber();
            if (last <= after) throw new IllegalStateException("Batch member cursor did not advance.");
            after = last;
        }
    }

    private boolean needsPreparation(ActiveBatch state) {
        if (state.batch.getStatus() == InSAR4SMDataBatch.Status.CLEANUP_PENDING) return false;
        if (!state.assignmentsComplete) return true;
        return pendingMembers(state).stream().anyMatch(aoi -> !state.prepared.containsKey(aoi.aoiId()));
    }

    /** Processing worker outcomes may only be recorded after durable AOI status update. */
    public synchronized void recordOutcome(Selection selection, BatchExecution execution) {
        Objects.requireNonNull(selection);
        Objects.requireNonNull(execution);
        ActiveBatch state = active.get(selection.batch().getJobId());
        long id = selection.aoi().aoiId();
        if (state == null || state.outstanding.get(id) != selection || !state.assignmentsComplete
                || selection.prepared() == null || !state.members.contains(id))
            throw new IllegalStateException("Selection is not a classified processing member.");
        requireReconciled(state);
        if (execution.inputs() != null && !execution.inputs().equals(state.inputs))
            throw new IllegalArgumentException("A processing worker cannot replace batch inputs.");
        PipelineOutcome outcome = Objects.requireNonNull(execution.outcome());
        var actual = requireAoi(state.batch.getJobId(), id).status();
        if (outcome == PipelineOutcome.COMPLETED) {
            if (!state.batch.isProcessed(id) || actual != InSAR4SMExecutionStatus.COMPLETED)
                throw new IllegalStateException("AOI completion not confirmed.");
            state.committed.add(id);
        } else if (outcome == PipelineOutcome.INSUFFICIENT_DATA
                && actual != InSAR4SMExecutionStatus.INSUFFICIENT_DATA) {
            throw new IllegalStateException("Insufficient AOI must be recorded before releasing reservation.");
        }
        state.prepared.remove(id);
        state.batch.removeCandidate(id);
        if (outcome == PipelineOutcome.COMPLETED || outcome == PipelineOutcome.INSUFFICIENT_DATA) {
            state.attempted.add(id);
            state.blocked.remove(id);
        } else {
            state.blocked.put(id, outcome);
        }
        state.outstanding.remove(id);
        if (state.outstanding.isEmpty()) state.groupOpen = false;
        publishState(state);
    }

    /** Unsubmitted reservations retain their tickets and remain queued. */
    public synchronized void releaseUnstartedSelections(List<Selection> selections) {
        Objects.requireNonNull(selections);
        if (selections.isEmpty()) return;
        ActiveBatch state = active.get(selections.getFirst().batch().getJobId());
        if (state == null || !state.groupOpen) throw new IllegalStateException("No active processing group.");
        requireReconciled(state);
        Set<Long> ids = new HashSet<>();
        for (Selection selection : selections) {
            long id = selection.aoi().aoiId();
            if (selection.batch() != state.batch || !ids.add(id) || state.outstanding.get(id) != selection
                    || state.batch.getActiveAoiIds().contains(id) || !pending(requireAoi(state.batch.getJobId(), id)))
                throw new IllegalStateException("Only unstarted pending reservations can be released.");
        }
        for (long id : ids) state.outstanding.remove(id);
        if (state.outstanding.isEmpty()) state.groupOpen = false;
        saveCheckpoint(state);
    }

    /** Rejection before assignment defers an AOI; actual processing insufficiency is terminal. */
    public boolean shouldDefer(Selection selection, PipelineOutcome outcome) {
        return selection.prepared() == null && !selection.seed() && outcome == PipelineOutcome.INSUFFICIENT_DATA;
    }

    public synchronized boolean hasActiveBatch(UUID jobId) {
        return active.containsKey(jobId) || repository.findOpenBatch(jobId).isPresent();
    }

    /** Call after processing workers and any predictive acquisition have drained.
     * Returns true if the current batch was closed (and a successor promoted, if present).
     */
    public synchronized boolean advanceAfterProcessing(UUID jobId) {
        ActiveBatch state = active.get(jobId);
        if (state == null) return false;
        requireReconciled(state);
        if (state.preparing || state.groupOpen || !state.outstanding.isEmpty() || state.batch.hasActiveAois())
            return false;
        checkBlocked(state);
        if (!state.assignmentsComplete || !pendingMembers(state).isEmpty()) return false;
        if (!canClose(state)) {
            if (repository.next(jobId).isPresent())
                throw retained(state, state.committed.contains(state.batch.getInitialAoiId())
                        ? PipelineOutcome.FAILED : PipelineOutcome.INSUFFICIENT_DATA,
                        "Batch retained: confirmed seed result is required for automatic cleanup.");
            return false;
        }
        ActiveBatch successor = predictive.get(jobId);
        if (successor != null && (successor.preparing || successor.batch.hasActiveAois())) return false;
        closeBatch(jobId, state);
        return true;
    }

    public synchronized void finishJob(UUID jobId) {
        ActiveBatch state = active.get(jobId);
        if (state != null && canClose(state)) {
            ActiveBatch successor = predictive.get(jobId);
            if (successor != null && successor.preparing)
                throw new IllegalStateException("Predictive acquisition must drain before finalization.");
            closeBatch(jobId, state);
        }
        // Unsuccessful/cancelled batches are deliberately retained for management.
    }

    private boolean canClose(ActiveBatch state) {
        var status = state.batch.getStatus();
        if (state.reconciliationRequired || state.preparing || state.groupOpen
                || !state.outstanding.isEmpty() || !state.blocked.isEmpty()
                || !state.assignmentsComplete || !state.attempted.containsAll(state.members)
                || !state.committed.contains(state.batch.getInitialAoiId())
                || !state.committed.equals(state.batch.getProcessedAoiIds())
                || state.batch.hasPendingCoveredAois() || state.batch.hasActiveAois()) return false;
        return status == InSAR4SMDataBatch.Status.READY
                || status == InSAR4SMDataBatch.Status.PROCESSING
                || status == InSAR4SMDataBatch.Status.CLEANUP_PENDING
                || status == InSAR4SMDataBatch.Status.CLEANED;
    }

    private void closeBatch(UUID jobId, ActiveBatch state) {
        if (!canClose(state)) throw retained(state, PipelineOutcome.FAILED, "Batch is not eligible for automatic cleanup.");
        ActiveBatch successor = predictive.get(jobId);
        if (successor != null) {
            requireReconciled(successor);
            if (successor.preparing || successor.batch.hasActiveAois())
                throw new IllegalStateException("Predictive acquisition must drain before cleanup.");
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

    private void requireReconciled(ActiveBatch state) {
        if (state.reconciliationRequired)
            throw retained(state, PipelineOutcome.FAILED, "Batch checkpoint requires reconciliation; files retained.");
    }

    private void checkBlocked(ActiveBatch state) {
        for (var block : state.blocked.entrySet()) {
            if (!pending(requireAoi(state.batch.getJobId(), block.getKey())))
                throw retained(state, block.getValue(), "Batch retained; retry or resume the blocked AOI first.");
        }
    }

    private RetainedBatchException retained(ActiveBatch state, PipelineOutcome outcome, String message) {
        return new RetainedBatchException(state.batch.getBatchId(), outcome, message);
    }

    private InSAR4SMAOIExecution requireAoi(UUID jobId, long aoiId) {
        return repository.findAoi(jobId, aoiId)
                .orElseThrow(() -> new IllegalStateException("Batch AOI no longer belongs to the job."));
    }

    private static boolean stopped(BooleanSupplier stop) {
        return Thread.currentThread().isInterrupted() || stop.getAsBoolean();
    }

    private long remainingInterval() {
        if (lastCleanupNanos == null || intervalNanos == 0) return 0;
        long elapsed = System.nanoTime() - lastCleanupNanos;
        return elapsed >= intervalNanos ? 0 : intervalNanos - Math.max(0, elapsed);
    }

    private void publishState(ActiveBatch state) {
        try {
            saveCheckpoint(state);
            repository.updateBatchStatus(state.batch.getJobId(), state.batch.getBatchId(), state.batch.getStatus());
        } catch (RuntimeException ex) {
            state.reconciliationRequired = true;
            throw ex;
        }
    }

    /** Only durable orchestration metadata is checkpointed. Scientific input
     * descriptors are rebuilt locally on resume and revalidated by the pipeline.
     * Keep the v2 archive format; added properties are backward compatible.
     */
    private void saveCheckpoint(ActiveBatch state) {
        var p = new Properties();
        p.setProperty("version", "2");
        p.setProperty("batch", state.batch.getBatchId().toString());
        p.setProperty("job", state.batch.getJobId().toString());
        p.setProperty("target", state.batch.getTargetDate().toString());
        p.setProperty("seed", Long.toString(state.batch.getInitialAoiId()));
        boolean seedFinished = state.attempted.contains(state.batch.getInitialAoiId());
        p.setProperty("seedFinished", Boolean.toString(seedFinished));
        p.setProperty("seedScreened", Boolean.toString(state.seedScreened));
        p.setProperty("seedInsufficient", Boolean.toString(seedFinished && !state.committed.contains(state.batch.getInitialAoiId())));
        p.setProperty("exhausted", Boolean.toString(state.assignmentsComplete));
        p.setProperty("assignmentsComplete", Boolean.toString(state.assignmentsComplete));
        p.setProperty("members", encodeIds(state.members));
        p.setProperty("attempted", encodeIds(state.attempted));
        p.setProperty("processed", encodeIds(state.committed));
        p.setProperty("blocked", encodeIds(state.blocked.keySet()));
        for (var block : state.blocked.entrySet()) {
            p.setProperty("blockedOutcome." + block.getKey(), block.getValue().name());
        }
        p.setProperty("inFlight", encodeIds(state.outstanding.keySet()));
        if (state.inputs != null && state.batch.isReady()) {
            var in = state.inputs;
            p.setProperty("input.start", in.start().toString());
            p.setProperty("input.end", in.end().toString());
            p.setProperty("input.era5End", in.era5End().toString());
            p.setProperty("input.margin", Integer.toString(in.marginMeters()));
            p.setProperty("input.minimum", Integer.toString(in.minimumTotalAcquisitions()));
            p.setProperty("input.minimumNisarCoveragePercent", Double.toString(in.minimumNisarCoveragePercent()));
            p.setProperty("input.chips", Integer.toString(in.chipFiles().size()));
            for (int i = 0; i < in.chipFiles().size(); i++) p.setProperty("input.chip." + i, in.chipFiles().get(i));
        }
        Path temporary = null;
        try {
            Path file = batchFile(state.batch, CHECKPOINT);
            temporary = Files.createTempFile(file.getParent(), "scheduler-", ".tmp");
            try (var out = Files.newOutputStream(temporary)) {
                p.store(out, "InSAR4SM batch scheduling checkpoint");
            }
            Files.move(temporary, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException ex) {
            state.reconciliationRequired = true;
            throw new UncheckedIOException("Could not save batch scheduling checkpoint.", ex);
        } catch (RuntimeException ex) {
            state.reconciliationRequired = true;
            throw ex;
        } finally {
            if (temporary != null) {
                try { Files.deleteIfExists(temporary); } catch (IOException ignored) { }
            }
        }
    }

    /**
     * Force durable checkpoint reconstruction on Resume/Retry. The execution
     * service must first verify that the job worker, both managers and every
     * scientific container have drained. Discard in-memory tickets, including
     * tickets pinned to an earlier scientific image; retain all files and SQL
     * state. An unresolved in-flight reservation is reconciled from the last
     * durable checkpoint and AOI status, not silently finalized here.
     */
    public synchronized void reloadOnRestart(UUID jobId) {
        Objects.requireNonNull(jobId);
        for (ActiveBatch state : new ActiveBatch[]{active.get(jobId), predictive.get(jobId)}) {
            if (state != null && (state.preparing || state.preparationRunning
                    || state.batch.hasActiveAois())) {
                throw new IllegalStateException("Batch work must drain before checkpoint reload.");
            }
        }
        active.remove(jobId);
        predictive.remove(jobId);
    }

    private void loadOpenBatches(UUID jobId) throws IOException {
        if (active.containsKey(jobId)) return;
        var rows = repository.findOpenBatches(jobId);
        if (rows.size() > 2) throw new IOException("Too many retained batches for automatic resume.");
        if (rows.isEmpty()) return;
        var current = restore(rows.getFirst());
        ActiveBatch successor = rows.size() == 2 ? restore(rows.get(1)) : null;
        active.put(jobId, current);
        if (successor != null) predictive.put(jobId, successor);
    }

    private ActiveBatch restore(InSAR4SMExecutionRepository.BatchRecord record) throws IOException {
        var seed = requireAoi(record.jobId(), record.seedAoiId());
        var batch = new InSAR4SMDataBatch(record.batchId(), record.jobId(),
                record.seedAoiId(), seed.aoiCode(), record.targetDate());
        var status = InSAR4SMDataBatch.Status.valueOf(record.status());
        Path file = batchFile(batch, CHECKPOINT);
        if (Files.notExists(file, LinkOption.NOFOLLOW_LINKS)) {
            if (record.assignmentsComplete() || !pending(seed)
                    || status == InSAR4SMDataBatch.Status.READY
                    || status == InSAR4SMDataBatch.Status.PROCESSING
                    || status == InSAR4SMDataBatch.Status.CLEANUP_PENDING)
                throw new IOException("Persisted batch checkpoint requires reconciliation.");
            return new ActiveBatch(batch, writeFootprint(batch), record.batchNumber());
        }
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) throw new IOException("Invalid batch checkpoint path.");
        var p = new Properties();
        try (var in = Files.newInputStream(file)) { p.load(in); }
        String version = required(p, "version");
        if ((!version.equals("1") && !version.equals("2"))
                || !record.batchId().toString().equals(p.getProperty("batch"))
                || !record.jobId().toString().equals(p.getProperty("job"))
                || !record.targetDate().toString().equals(p.getProperty("target"))
                || !Long.toString(record.seedAoiId()).equals(p.getProperty("seed")))
            throw new IOException("Batch checkpoint does not match the database.");

        ActiveBatch state = new ActiveBatch(batch, writeFootprint(batch), record.batchNumber());
        // SQL is authoritative if a restart occurred between the assignment
        // transaction and the second checkpoint write.
        state.assignmentsComplete = record.assignmentsComplete();
        state.seedScreened = state.assignmentsComplete || (p.containsKey("seedScreened")
                ? flag(p, "seedScreened") : flag(p, "seedFinished"));
        if (state.assignmentsComplete) state.members.addAll(decodeIds(required(p, "members")));
        else if ("true".equals(p.getProperty("assignmentsComplete"))) throw new IOException("Batch assignment flag mismatch.");
        for (long id : decodeIds(required(p, "attempted"))) {
            if (requireAoi(record.jobId(), id).status().isTerminal()) state.attempted.add(id);
        }
        for (long id : decodeIds(required(p, "processed"))) {
            if (requireAoi(record.jobId(), id).status() != InSAR4SMExecutionStatus.COMPLETED)
                throw new IOException("Processed AOI has no confirmed database completion.");
            state.committed.add(id);
            state.attempted.add(id);
        }
        for (long id : state.members) {
            var aoi = requireAoi(record.jobId(), id);
            if (!Objects.equals(aoi.batchNumber(), record.batchNumber()))
                throw new IOException("Persisted batch member number mismatch.");
            switch (aoi.status()) {
                case COMPLETED -> { state.committed.add(id); state.attempted.add(id); }
                case INSUFFICIENT_DATA -> state.attempted.add(id);
                case FAILED -> state.blocked.put(id, PipelineOutcome.FAILED);
                case CANCELLED -> throw new IOException("Cancelled batch member requires reconciliation.");
                default -> { if (!pending(aoi)) throw new IOException("Unrecovered batch member."); }
            }
        }
        boolean legacy = version.equals("1");
        for (long id : decodeIds(p.getProperty("blocked", ""))) {
            var aoi = requireAoi(record.jobId(), id);
            if (state.attempted.contains(id)) continue;
            PipelineOutcome outcome = PipelineOutcome.valueOf(required(p, legacy ? "blockedOutcome" : "blockedOutcome." + id));
            if (!Set.of(PipelineOutcome.FAILED, PipelineOutcome.CANCELLED, PipelineOutcome.CREDENTIALS_REQUIRED).contains(outcome))
                throw new IOException("Invalid blocked outcome.");
            state.blocked.put(id, outcome);
        }
        for (long id : decodeIds(p.getProperty("inFlight", ""))) {
            var aoi = requireAoi(record.jobId(), id);
            if (state.attempted.contains(id)) continue;
            if (!pending(aoi) && aoi.status() != InSAR4SMExecutionStatus.FAILED)
                throw new IOException("Unrecovered in-flight AOI.");
            state.blocked.putIfAbsent(id, PipelineOutcome.CANCELLED);
        }

        if (p.containsKey("input.start")) {
            if (status != InSAR4SMDataBatch.Status.READY && status != InSAR4SMDataBatch.Status.PROCESSING
                    && status != InSAR4SMDataBatch.Status.CLEANUP_PENDING)
                throw new IOException("Checkpoint input status requires reconciliation.");
            int count = Integer.parseInt(required(p, "input.chips"));
            if (count < 1 || count > p.size()) throw new IOException("Invalid checkpoint chip count.");
            var chips = new ArrayList<String>(count);
            for (int i = 0; i < count; i++) chips.add(required(p, "input.chip." + i));
            double threshold = repository.find(record.jobId()).orElseThrow().configuration().getMinimumNisarCoveragePercent();
            if (p.containsKey("input.minimumNisarCoveragePercent")
                    && Double.compare(Double.parseDouble(required(p, "input.minimumNisarCoveragePercent")), threshold) != 0)
                throw new IOException("Checkpoint coverage threshold differs from job configuration.");
            state.inputs = new BatchInputs(record.batchId(),
                    Instant.parse(required(p, "input.start")), Instant.parse(required(p, "input.end")),
                    Integer.parseInt(required(p, "input.margin")), Integer.parseInt(required(p, "input.minimum")),
                    chips, Instant.parse(required(p, "input.era5End")), threshold);
            batch.markAcquiring();
            batch.setHistoricalPeriod(state.inputs.start(), state.inputs.end());
            batch.setDemAvailable(true);
            batch.setEra5Available(true);
            batch.setSarAvailable(true);
            batch.markReady();
            for (long id : state.committed) { batch.markFullyCovered(id); batch.markProcessed(id); }
            if (status == InSAR4SMDataBatch.Status.PROCESSING) batch.markProcessing();
            if (status == InSAR4SMDataBatch.Status.CLEANUP_PENDING) {
                if (!canClose(state)) throw new IOException("Pending cleanup requires reconciliation.");
                batch.markCleanupPending();
            }
        } else if (state.assignmentsComplete || !state.committed.isEmpty()
                || status == InSAR4SMDataBatch.Status.CLEANUP_PENDING
                || status == InSAR4SMDataBatch.Status.READY || status == InSAR4SMDataBatch.Status.PROCESSING) {
            throw new IOException("Missing reusable input checkpoint.");
        }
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
