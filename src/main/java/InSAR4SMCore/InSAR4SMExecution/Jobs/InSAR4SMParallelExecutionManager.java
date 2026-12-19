package InSAR4SMCore.InSAR4SMExecution.Jobs;

import org.springframework.stereotype.Service;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BooleanSupplier;

/** Executes a bounded group of already reserved AOIs. The scheduler owns durable reservations. */
@Service
public class InSAR4SMParallelExecutionManager {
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

    /**
     * Runs one reserved batch, with at most workers tasks in flight.
     * mayDispatch is checked before each submission; it must account for
     * existing reservations and must not count this group's workers twice.
     * The task owns database transitions and container cancellation handling.
     * Returns only after all submitted tasks have exited, including on interruption.
     */
    public <T> BatchOutcome<T> executeBatch(UUID jobId, int workers,
            List<InSAR4SMAOIExecution> reserved, BooleanSupplier mayDispatch,
            AoiTask<T> task) throws InterruptedException, ExecutionException {
        Objects.requireNonNull(jobId);
        Objects.requireNonNull(mayDispatch);
        Objects.requireNonNull(task);
        if (workers < 1) throw new IllegalArgumentException("Workers must be positive.");
        List<InSAR4SMAOIExecution> queue = List.copyOf(reserved);
        Set<Long> ids = new HashSet<>();
        for (var aoi : queue) {
            if (!jobId.equals(aoi.jobId()) || aoi.aoiId() <= 0 || !ids.add(aoi.aoiId())
                    || aoi.status().isTerminal()) {
                throw new IllegalArgumentException("Invalid or duplicate reserved AOI.");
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
            pool = Executors.newFixedThreadPool(Math.min(workers, queue.size()));
            var completion = new ExecutorCompletionService<Outcome<T>>(pool);
            List<Outcome<T>> results = new ArrayList<>();
            int cursor = 0, inFlight = 0;
            while (cursor < queue.size() || inFlight > 0) {
                while (cursor < queue.size() && inFlight < workers) {
                    if (!mayDispatch.getAsBoolean()) break;
                    synchronized (session) {
                        if (session.stop) break;
                        var aoi = queue.get(cursor);
                        session.active.add(aoi.aoiId());
                        completion.submit(() -> {
                            try {
                                return new Outcome<>(aoi, task.execute(aoi), null);
                            } catch (Exception failure) {
                                return new Outcome<T>(aoi, null, failure);
                            } finally {
                                synchronized (session) { session.active.remove(aoi.aoiId()); }
                            }
                        });
                        cursor++;
                        inFlight++;
                    }
                }
                if (inFlight == 0) break;
                results.add(completion.take().get());
                inFlight--;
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
