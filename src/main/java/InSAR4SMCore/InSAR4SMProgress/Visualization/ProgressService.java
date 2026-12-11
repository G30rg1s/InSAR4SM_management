package InSAR4SMCore.InSAR4SMProgress.Visualization;

import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class ProgressService {

    private final Map<String, ProgressState> states =
            new ConcurrentHashMap<>();

    private record ProgressState(
            String key,
            String stage,
            String status,
            long processed,
            long total,
            String unit,
            long startedAt,
            long finishedAt,
            String message
    ) {}

    public void start(
            String key,
            String stage,
            long total,
            String unit
    ) {

        states.put(
                key,
                new ProgressState(
                        key,
                        stage,
                        "RUNNING",
                        0,
                        total,
                        unit,
                        System.nanoTime(),
                        0,
                        stage
                )
        );
    }

    public void update(
            String key,
            long processed,
            String message
    ) {

        states.computeIfPresent(
                key,
                (k, old) -> {

                    if (!"RUNNING".equals(old.status())) {
                        return old;
                    }

                    return new ProgressState(
                            old.key(),
                            old.stage(),
                            old.status(),
                            processed,
                            old.total(),
                            old.unit(),
                            old.startedAt(),
                            0,
                            message
                    );
                }
        );
    }

    public void complete(
            String key,
            String message
    ) {
        finish(key, "COMPLETED", message);
    }

    public void skip(
            String key,
            String message
    ) {
        finish(key, "SKIPPED", message);
    }

    public void fail(
            String key,
            String message
    ) {
        finish(key, "FAILED", message);
    }

    private void finish(
            String key,
            String status,
            String message
    ) {

        states.computeIfPresent(
                key,
                (k, old) -> {

                    long processed = old.processed();

                    if (("COMPLETED".equals(status)
                            || "SKIPPED".equals(status))
                            && old.total() >= 0) {

                        processed = old.total();
                    }

                    return new ProgressState(
                            old.key(),
                            old.stage(),
                            status,
                            processed,
                            old.total(),
                            old.unit(),
                            old.startedAt(),
                            System.nanoTime(),
                            message
                    );
                }
        );
    }

    public ProgressSnapshot get(String key) {

        ProgressState state = states.get(key);

        if (state == null) {
            return null;
        }

        long end = state.finishedAt() == 0
                ? System.nanoTime()
                : state.finishedAt();

        double elapsed = Math.max(
                0,
                (end - state.startedAt())
                        / 1_000_000_000.0
        );

        boolean successful =
                "COMPLETED".equals(state.status())
                        || "SKIPPED".equals(state.status());

        boolean running =
                "RUNNING".equals(state.status());

        Double percentage = null;

        if (successful) {

            percentage = 100.0;

        } else if (state.total() > 0) {

            percentage = Math.min(
                    100.0,
                    state.processed() * 100.0
                            / state.total()
            );
        }

        double speed = 0.0;

        if (elapsed > 0
                && !"SKIPPED".equals(state.status())) {

            speed = state.processed() / elapsed;
        }

        Long eta = null;

        if (successful) {

            eta = 0L;

        } else if (running
                && elapsed >= 2
                && speed > 0
                && state.total() >= 0) {

            long remaining = Math.max(
                    0,
                    state.total() - state.processed()
            );

            eta = (long) Math.ceil(
                    remaining / speed
            );
        }

        return new ProgressSnapshot(
                state.key(),
                state.stage(),
                state.status(),
                state.processed(),
                state.total(),
                state.unit(),
                percentage,
                speed,
                (long) elapsed,
                eta,
                state.message()
        );
    }

    public List<ProgressSnapshot> getAll() {

        return states.keySet()
                .stream()
                .sorted()
                .map(this::get)
                .filter(Objects::nonNull)
                .toList();
    }

    public void clear(String key) {
        states.remove(key);
    }
}