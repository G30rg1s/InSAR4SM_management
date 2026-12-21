package InSAR4SMCore.InSAR4SMExecution.Acquisition;

import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMAOISchedulingService.PreparationResult;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMExecutionService.PipelineOutcome;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

/**
 * One predictive acquisition slot, counted in the configured worker budget.
 * A reservation covers the complete next-batch preparation, not just downloads.
 * The scheduler owns durable batch/AOI reservations and membership.
 */
@Service
public class InSAR4SMPredictiveAcquisitionManager {
    private final ExecutorService executor = Executors.newSingleThreadExecutor();
    private Slot slot;
    private boolean closed;

    /** The scheduler's actual classification outcome, including non-success outcomes. */
    public record PreparedBatch(InSAR4SMDataBatch batch, PreparationResult preparation) {
        public PreparedBatch {
            Objects.requireNonNull(batch);
            Objects.requireNonNull(preparation);
            Objects.requireNonNull(preparation.outcome());
            if (preparation.eligibleCount() < 0
                    || preparation.inputs() != null
                    && !batch.getBatchId().equals(preparation.inputs().batchId())) {
                throw new IllegalArgumentException("Invalid predictive preparation result.");
            }
            if (preparation.outcome() == PipelineOutcome.COMPLETED
                    && preparation.assignmentsComplete()
                    && (preparation.inputs() == null || !batch.isReady())) {
                throw new IllegalArgumentException("Classified batch has no ready inputs.");
            }
        }

        /**
         * Source compatibility with seed-only callers. Such a result has not
         * been classified, and start() deliberately refuses to publish it
         * as successful preparation.
         */
        @Deprecated
        public PreparedBatch(InSAR4SMDataBatch batch, InSAR4SMDataBatchService.BatchInputs inputs) {
            this(batch, new PreparationResult(PipelineOutcome.COMPLETED,
                    Objects.requireNonNull(inputs), false, 0));
        }

        public InSAR4SMDataBatchService.BatchInputs inputs() { return preparation.inputs(); }
        public PipelineOutcome outcome() { return preparation.outcome(); }
        public boolean assignmentsComplete() { return preparation.assignmentsComplete(); }
        public int eligibleCount() { return preparation.eligibleCount(); }

        public boolean readyForProcessing() {
            return outcome() == PipelineOutcome.COMPLETED && assignmentsComplete()
                    && inputs() != null && batch.isReady() && !batch.hasActiveAois();
        }
    }

    /**
     * Run the scheduler's complete prepareBatch operation: online seed/time
     * extension, coverage and dry acquisition screening for all eligible AOIs,
     * and atomic membership publication. This callback MUST also run on an
     * early stop, so the scheduler can release its preparation reservation.
     * Return the actual outcome; do not convert insufficient data, pause or
     * credentials-required into a successful classification.
     */
    @FunctionalInterface
    public interface Preparation {
        PreparedBatch prepare(BooleanSupplier stopRequested) throws Exception;
    }

    private static final class Slot {
        final UUID jobId;
        final UUID batchId;
        final AtomicBoolean stop = new AtomicBoolean();
        Future<PreparedBatch> future;
        Slot(UUID jobId, UUID batchId) {
            this.jobId = jobId;
            this.batchId = batchId;
        }
    }

    /**
     * Start only after scheduler reservation and resource admission have
     * succeeded. If this call returns false or throws, the caller must release
     * that unstarted scheduler preparation reservation.
     */
    public synchronized boolean start(UUID jobId, UUID processingBatchId,
                                      UUID nextBatchId, Preparation preparation) {
        Objects.requireNonNull(jobId);
        Objects.requireNonNull(processingBatchId);
        Objects.requireNonNull(nextBatchId);
        Objects.requireNonNull(preparation);
        if (processingBatchId.equals(nextBatchId)) {
            throw new IllegalArgumentException("Predictive batch must differ from processing batch.");
        }
        if (closed) throw new IllegalStateException("Predictive manager is closed.");
        if (slot != null) return false;
        Slot next = new Slot(jobId, nextBatchId);
        // Publish the slot under the monitor before handing off to the executor.
        // isPreparing/occupiesWorker cannot see an unregistered submitted task.
        slot = next;
        try {
            next.future = executor.submit(() -> {
                // Even if stop was requested before the worker started, enter
                // the scheduler callback. It owns release of the reservation.
                PreparedBatch result = Objects.requireNonNull(preparation.prepare(next.stop::get));
                if (!jobId.equals(result.batch().getJobId())
                        || !nextBatchId.equals(result.batch().getBatchId())) {
                    throw new IllegalStateException("Unexpected predictive batch identity.");
                }
                if (result.batch().hasActiveAois()) {
                    throw new IllegalStateException("Predictive preparation returned with active AOI leases.");
                }
                if (result.outcome() == PipelineOutcome.COMPLETED && !result.readyForProcessing()) {
                    throw new IllegalStateException("Predictive batch classification is incomplete.");
                }
                return result;
            });
            return true;
        } catch (RuntimeException failure) {
            // No submitted task: the caller must release the scheduler's
            // unstarted preparation reservation.
            slot = null;
            throw failure;
        }
    }

    public synchronized Optional<UUID> reservedBatch(UUID jobId) {
        Objects.requireNonNull(jobId);
        return slot != null && slot.jobId.equals(jobId)
                ? Optional.of(slot.batchId) : Optional.empty();
    }

    public synchronized boolean isPreparing(UUID jobId) {
        return reservedBatch(jobId).isPresent() && !slot.future.isDone();
    }

    /**
     * Pass as the processing manager's acquisitionReserved supplier, bound to
     * the exact reserved batch. True while submitted or executing, including
     * classification and callback cleanup. False as soon as the task exits,
     * even if its result still awaits acknowledgement. No future is cancelled:
     * a stop request alone must never release the worker budget.
     */
    public synchronized boolean occupiesWorker(UUID jobId, UUID batchId) {
        Objects.requireNonNull(jobId);
        Objects.requireNonNull(batchId);
        if (slot == null) return false;
        Slot current = requireSlot(jobId, batchId);
        return !current.future.isDone();
    }

    /** Cooperative stop: do not release the slot while a container may still use its files. */
    public synchronized void requestStop(UUID jobId) {
        if (reservedBatch(jobId).isPresent()) slot.stop.set(true);
    }

    /**
     * Call after current workers drain. Expected pipeline outcomes are returned
     * unchanged; unexpected failures are propagated. An interrupted waiter
     * leaves the slot intact for later recovery.
     */
    public PreparedBatch await(UUID jobId, UUID batchId)
            throws InterruptedException, ExecutionException {
        Slot current;
        synchronized (this) {
            current = requireSlot(jobId, batchId);
        }
        return current.future.get();
    }

    /**
     * Release batch ownership only after preparation has exited and the caller
     * has handled its scheduler outcome. Until then no new predictive batch
     * may start, even though its processing worker slot is available.
     */
    public synchronized void acknowledge(UUID jobId, UUID batchId) {
        Slot current = requireSlot(jobId, batchId);
        if (!current.future.isDone()) {
            throw new IllegalStateException("Predictive acquisition still running.");
        }
        slot = null;
    }

    private Slot requireSlot(UUID jobId, UUID batchId) {
        if (slot == null || !slot.jobId.equals(jobId) || !slot.batchId.equals(batchId)) {
            throw new IllegalStateException("No matching predictive acquisition.");
        }
        return slot;
    }

    @PreDestroy
    public synchronized void shutdown() {
        closed = true;
        if (slot != null) slot.stop.set(true);
        executor.shutdown();
    }
}
