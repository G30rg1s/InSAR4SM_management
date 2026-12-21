package InSAR4SMCore.InSAR4SMExecution.Jobs;

import org.springframework.stereotype.Service;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BooleanSupplier;

/**
 * Executes the processing queue of a classified batch within the job's total
 * worker budget. The scheduler owns durable AOI reservations; predictive
 * acquisition owns at most one slot of the same budget.
 */
@Service
public class InSAR4SMParallelExecutionManager {
    private static final long ACQUISITION_POLL_MILLIS = 100;
    private final ConcurrentMap<UUID, Session> sessions = new ConcurrentHashMap<>();

    @FunctionalInterface
    public interface AoiTask<T> {
        T execute(InSAR4SMAOIExecution aoi) throws Exception;
    }

    public record Outcome<T>(InSAR4SMAOIExecution aoi, T result, Exception failure) {
        public boolean succeeded() { return failure == null; }
    }

    public record BatchOutcome<T>(List<Outcome<T>> completed,
                                  List<InSAR4SMAOIExecution> notStarted) {
        public BatchOutcome {
            completed = List.copyOf(completed);
            notStarted = List.copyOf(notStarted);
        }
    }

    private static final class Session {
        boolean stop;
        final Set<Long> active = new HashSet<>();
    }

    /** Stops further dispatch; running tasks must be drained or cancelled by orchestration. */
    public boolean stopDispatch(UUID jobId) {
        Session session = sessions.get(Objects.requireNonNull(jobId));
        if (session == null) return false;
        synchronized (session) { session.stop = true; }
        return true;
    }

    public Set<Long> activeAois(UUID jobId) {
        Session session = sessions.get(Objects.requireNonNull(jobId));
        if (session == null) return Set.of();
        synchronized (session) { return Set.copyOf(session.active); }
    }

    public boolean isActive(UUID jobId) { return sessions.containsKey(jobId); }

    /** Compatibility entry point: there is no concurrent acquisition reservation. */
    public <T> BatchOutcome<T> executeBatch(UUID jobId, int workers,
            List<InSAR4SMAOIExecution> reserved, BooleanSupplier mayDispatch,
            AoiTask<T> task) throws InterruptedException, ExecutionException {
        return executeBatch(jobId, workers, reserved, mayDispatch, () -> false, task);
    }

    /**
     * Run one completely classified batch; totalWorkers includes acquisition.
     *
     * The acquisition reservation must be visible BEFORE processing begins and
     * remain true until the predictive task (including classification and
     * cleanup of its local leases) has exited. It may change from true to false
     * once, freeing one slot. A new acquisition must not start mid-group.
     *
     * With six workers, five processing tasks run during acquisition, then up
     * to six as soon as the acquisition slot is released. With one worker and
     * a reserved acquisition slot, no processing is started until it is free.
     *
     * mayDispatch is a stop/permission check, not a worker-count check. The
     * scheduler provides the entire ready queue and the task owns durable
     * status updates, processing leases and container cancellation handling.
     * Returns only after all submitted tasks have exited, including on interruption.
     */
    public <T> BatchOutcome<T> executeBatch(UUID jobId, int totalWorkers,
            List<InSAR4SMAOIExecution> reserved, BooleanSupplier mayDispatch,
            BooleanSupplier acquisitionReserved, AoiTask<T> task)
            throws InterruptedException, ExecutionException {
        Objects.requireNonNull(jobId);
        Objects.requireNonNull(mayDispatch);
        Objects.requireNonNull(acquisitionReserved);
        Objects.requireNonNull(task);
        if (totalWorkers < 1) throw new IllegalArgumentException("Workers must be positive.");
        List<InSAR4SMAOIExecution> queue = List.copyOf(reserved);
        Set<Long> ids = new HashSet<>();
        Integer batchNumber = queue.isEmpty() ? null : queue.getFirst().batchNumber();
        for (var aoi : queue) {
            if (!jobId.equals(aoi.jobId()) || aoi.aoiId() <= 0 || !ids.add(aoi.aoiId())
                    || aoi.status().isTerminal() || batchNumber == null
                    || !batchNumber.equals(aoi.batchNumber())) {
                throw new IllegalArgumentException("Invalid, duplicate or unclassified reserved AOI.");
            }
        }
        if (queue.isEmpty()) return new BatchOutcome<>(List.of(), List.of());
        Session session = new Session();
        if (sessions.putIfAbsent(jobId, session) != null) {
            throw new IllegalStateException("Parallel batch already active for job.");
        }
        ExecutorService pool = null;
        boolean interrupted = false;
        try {
            pool = Executors.newFixedThreadPool(Math.min(totalWorkers, queue.size()));
            var completion = new ExecutorCompletionService<Outcome<T>>(pool);
            List<Outcome<T>> results = new ArrayList<>();
            int cursor = 0, inFlight = 0;
            boolean dispatchStopped = false;
            boolean acquisitionSlotReleased = false;
            while (cursor < queue.size() || inFlight > 0) {
                if (Thread.currentThread().isInterrupted()) throw new InterruptedException();

                // The slot belongs to acquisition until its task has exited.
                // Do not infer completion from an AOI stage or from a prepared
                // result published before the acquisition task has drained.
                boolean acquisitionActive = acquisitionReserved.getAsBoolean();
                if (acquisitionActive && acquisitionSlotReleased) {
                    throw new IllegalStateException("Acquisition cannot restart within an active processing batch.");
                }
                if (!acquisitionActive) acquisitionSlotReleased = true;
                int capacity = totalWorkers - (acquisitionActive ? 1 : 0);

                while (!dispatchStopped && cursor < queue.size() && inFlight < capacity) {
                    if (!mayDispatch.getAsBoolean()) {
                        dispatchStopped = true;
                        break;
                    }
                    synchronized (session) {
                        if (session.stop) {
                            dispatchStopped = true;
                            break;
                        }
                        var aoi = queue.get(cursor);
                        session.active.add(aoi.aoiId());
                        try {
                            completion.submit(() -> {
                                try {
                                    return new Outcome<>(aoi, task.execute(aoi), null);
                                } catch (Exception failure) {
                                    return new Outcome<T>(aoi, null, failure);
                                } finally {
                                    synchronized (session) { session.active.remove(aoi.aoiId()); }
                                }
                            });
                        } catch (RuntimeException failure) {
                            session.active.remove(aoi.aoiId());
                            throw failure;
                        }
                        cursor++;
                        inFlight++;
                    }
                }

                synchronized (session) {
                    if (session.stop) dispatchStopped = true;
                }
                if (inFlight == 0) {
                    if (dispatchStopped || cursor == queue.size()
                            || !mayDispatch.getAsBoolean()) break;
                    // In serial mode an acquisition may temporarily own the
                    // only slot. Wait cooperatively rather than ending the batch
                    // with its entire processing queue still unstarted.
                    TimeUnit.MILLISECONDS.sleep(ACQUISITION_POLL_MILLIS);
                    continue;
                }

                // Recheck the acquisition reservation even when none of the
                // current processing tasks has completed. Otherwise the newly
                // available worker would remain idle until a processing result.
                boolean waitingForCapacity = !dispatchStopped
                        && cursor < queue.size() && acquisitionActive;
                Future<Outcome<T>> future = waitingForCapacity
                        ? completion.poll(ACQUISITION_POLL_MILLIS, TimeUnit.MILLISECONDS)
                        : completion.take();
                if (future != null) {
                    results.add(future.get());
                    inFlight--;
                }
            }
            return new BatchOutcome<>(results, queue.subList(cursor, queue.size()));
        } catch (InterruptedException exception) {
            interrupted = true;
            throw exception;
        } finally {
            synchronized (session) { session.stop = true; }
            if (pool != null) {
                // Do not release the session while a worker may still use batch files.
                pool.shutdown();
                for (;;) {
                    try {
                        if (pool.awaitTermination(1, TimeUnit.DAYS)) break;
                    } catch (InterruptedException exception) { interrupted = true; }
                }
            }
            sessions.remove(jobId, session);
            if (interrupted) Thread.currentThread().interrupt();
        }
    }
}
