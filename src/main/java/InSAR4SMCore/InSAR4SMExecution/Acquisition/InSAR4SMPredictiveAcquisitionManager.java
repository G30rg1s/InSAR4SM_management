package InSAR4SMCore.InSAR4SMExecution.Acquisition;

import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

/** One predictive acquisition slot. The scheduler owns durable batch/AOI reservations. */
@Service
public class InSAR4SMPredictiveAcquisitionManager {
    private final ExecutorService executor = Executors.newSingleThreadExecutor();
    private Slot slot;
    private boolean closed;

    public record PreparedBatch(InSAR4SMDataBatch batch,
                                InSAR4SMDataBatchService.BatchInputs inputs) {
        public PreparedBatch {
            Objects.requireNonNull(batch);
            Objects.requireNonNull(inputs);
            if (!batch.getBatchId().equals(inputs.batchId()) || !batch.isReady()) {
                throw new IllegalArgumentException("Prepared batch identity or state mismatch.");
            }
        }
    }

    /** Acquire and screen a durably reserved next batch using existing pipeline logic.
     * Observe stopRequested between operations; retain incomplete data on failure. */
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

    /** Start only after scheduler reservation and resource admission have succeeded. */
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
        next.future = executor.submit(() -> {
            if (next.stop.get()) throw new InterruptedException("Preparation stopped.");
            PreparedBatch result = Objects.requireNonNull(preparation.prepare(next.stop::get));
            if (!jobId.equals(result.batch().getJobId())
                    || !nextBatchId.equals(result.batch().getBatchId())) {
                throw new IllegalStateException("Unexpected predictive batch identity.");
            }
            return result;
        });
        slot = next;
        return true;
    }

    public synchronized Optional<UUID> reservedBatch(UUID jobId) {
        Objects.requireNonNull(jobId);
        return slot != null && slot.jobId.equals(jobId)
                ? Optional.of(slot.batchId) : Optional.empty();
    }

    public synchronized boolean isPreparing(UUID jobId) {
        return reservedBatch(jobId).isPresent() && !slot.future.isDone();
    }

    /** Cooperative stop: do not release the slot while a container may still use its files. */
    public synchronized void requestStop(UUID jobId) {
        if (reservedBatch(jobId).isPresent()) slot.stop.set(true);
    }

    /** Call after current workers drain. Failure is propagated, never treated as readiness.
     * An interrupted waiter leaves the slot intact for later recovery. */
    public PreparedBatch await(UUID jobId, UUID batchId)
            throws InterruptedException, ExecutionException {
        Slot current;
        synchronized (this) {
            current = requireSlot(jobId, batchId);
        }
        return current.future.get();
    }

    /** Scheduler calls only after persisting the outcome and transferring ownership. */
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
