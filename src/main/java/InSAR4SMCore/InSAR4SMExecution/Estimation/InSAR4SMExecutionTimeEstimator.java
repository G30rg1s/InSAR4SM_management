package InSAR4SMCore.InSAR4SMExecution.Estimation;

import org.springframework.stereotype.Service;
import java.util.Objects;
import InSAR4SMCore.InSAR4SMExecution.Estimation.InSAR4SMExecutionMetrics.Phase;

/** Estimates a two-batch pipeline: one processing batch and one prefetched batch. */
@Service
public class InSAR4SMExecutionTimeEstimator {
    private final InSAR4SMExecutionMetricsService metrics;

    public InSAR4SMExecutionTimeEstimator(InSAR4SMExecutionMetricsService metrics) {
        this.metrics = Objects.requireNonNull(metrics);
    }

    public record Estimate(long aoiCount, int workers, int assumedAoisPerBatch,
                           long estimatedBatches, double acquisitionSeconds,
                           double processingSeconds, double estimatedTotalSeconds,
                           double acquisitionSecondsPerBatch, double aoiSeconds,
                           long acquisitionSamples, long aoiSamples,
                           boolean available, String limitation) {}

    /** Batch size is a scenario assumption, not a measured coverage guarantee.
     * AOI_TOTAL must exclude shared acquisition and cleanup, and include local preparation.
     * The seed is processed alone before the remaining AOIs in its batch.
     */
    public Estimate estimate(long aoiCount, int workers, int assumedAoisPerBatch) {
        if (aoiCount <= 0 || workers <= 0 || assumedAoisPerBatch <= 0)
            throw new IllegalArgumentException("AOI count, workers and batch size must be positive.");
        long batches = 1 + (aoiCount - 1) / assumedAoisPerBatch;
        var acquisition = metrics.statistics(Phase.BATCH_ACQUISITION);
        var aoi = metrics.statistics(Phase.AOI_TOTAL);
        var cleanup = metrics.statistics(Phase.BATCH_CLEANUP);
        long ac = acquisition.map(InSAR4SMExecutionMetricsService.PhaseStatistics::sampleCount).orElse(0L);
        long pc = aoi.map(InSAR4SMExecutionMetricsService.PhaseStatistics::sampleCount).orElse(0L);
        if (ac == 0 || pc == 0)
            return new Estimate(aoiCount, workers, assumedAoisPerBatch, batches,
                    0, 0, 0, 0, 0, ac, pc, false,
                    "Insufficient measured acquisition or AOI timing data.");
        double a = acquisition.orElseThrow().meanSeconds();
        double p = aoi.orElseThrow().meanSeconds();
        double c = cleanup.map(InSAR4SMExecutionMetricsService.PhaseStatistics::meanSeconds).orElse(0.0);
        if (!Double.isFinite(a) || !Double.isFinite(p) || !Double.isFinite(c) || a <= 0 || p <= 0 || c < 0)
            throw new IllegalStateException("Invalid timing statistics.");
        long lastSize = 1 + (aoiCount - 1) % assumedAoisPerBatch;
        double full = waves(assumedAoisPerBatch, workers) * p;
        double last = waves(lastSize, workers) * p;
        double processing = (batches - 1) * full + last;
        // Cleanup is conservatively serialized at each batch boundary.
        double total = a + (batches - 1) * Math.max(a, full) + last + batches * c;
        return new Estimate(aoiCount, workers, assumedAoisPerBatch, batches,
                batches * a, processing, total, a, p, ac, pc, true,
                "Scenario estimate assuming full overlap, uniform batch sizes and measured mean durations; "
                + "coverage, retries, resource contention and unmeasured overhead may change actual duration."
                + (cleanup.isEmpty() ? " Cleanup timing unavailable." : ""));
    }

    private static long waves(long size, int workers) {
        return size == 1 ? 1 : 2 + (size - 2) / workers;
    }
}
