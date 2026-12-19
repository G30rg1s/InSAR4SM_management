package InSAR4SMCore.InSAR4SMExecution.Acquisition;

import InSAR4SMCore.InSAR4SMExecution.Acquisition.InSAR4SMDataBatchService.BatchInputs;
import InSAR4SMCore.InSAR4SMExecution.Acquisition.InSAR4SMDataBatchService.CoverageAssessment;
import InSAR4SMCore.InSAR4SMExecution.Acquisition.DryAcquisitionSearchService.SearchAssessment;
import org.springframework.stereotype.Service;

import java.util.Objects;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/** Pre-dispatch screening. Durable reservations remain the scheduler's responsibility. */
@Service
public class InSAR4SMBatchCoverageService {
    private final InSAR4SMDataBatchService batchService;
    private final DryAcquisitionSearchService dryService;

    public InSAR4SMBatchCoverageService(InSAR4SMDataBatchService batchService,
                                       DryAcquisitionSearchService dryService) {
        this.batchService = Objects.requireNonNull(batchService);
        this.dryService = Objects.requireNonNull(dryService);
    }

    public enum Status { ELIGIBLE, NOT_COVERED, INSUFFICIENT_DRY, ALREADY_ACTIVE_OR_PROCESSED }

    public record Assessment(Status status, CoverageAssessment coverage,
                             SearchAssessment dryAssessment) {
        public boolean eligible() { return status == Status.ELIGIBLE; }
    }

    /** The evaluator must prepare and assess the exact AOI and batch inputs,
     * using the existing scientific pipeline, without extending the batch. */
    @FunctionalInterface
    public interface DryEvaluator {
        SearchAssessment evaluate(InSAR4SMDataBatch batch, BatchInputs inputs,
                                  String executionId, long aoiId, String aoiCode,
                                  int minimumDryAcquisitions, String pinnedImageId,
                                  BooleanSupplier stopRequested, Consumer<String> log)
                throws Exception;
    }

    public Assessment assess(InSAR4SMDataBatch batch, BatchInputs inputs,
                             long aoiId, String aoiCode, int minimumDryAcquisitions,
                             String pinnedImageId, DryEvaluator evaluator,
                             BooleanSupplier stopRequested, Consumer<String> log)
            throws Exception {
        Objects.requireNonNull(batch);
        Objects.requireNonNull(inputs);
        Objects.requireNonNull(evaluator);
        Objects.requireNonNull(stopRequested);
        Objects.requireNonNull(log);
        if (aoiId <= 0 || aoiCode == null || !aoiCode.matches("AOI-\\d+-\\d+")) {
            throw new IllegalArgumentException("Invalid AOI identity.");
        }
        dryService.hasEnoughDryAcquisitions(java.util.List.of(), minimumDryAcquisitions);
        checkStop(stopRequested);
        synchronized (batch) {
            if (!batch.isReady() || !batch.getBatchId().equals(inputs.batchId())
                    || !inputs.start().equals(batch.getHistoricalStart())
                    || !inputs.end().equals(batch.getHistoricalEnd())) {
                throw new IllegalStateException("Batch inputs do not match ready batch.");
            }
            if (!batch.tryAcquireAoi(aoiId)) {
                return new Assessment(Status.ALREADY_ACTIVE_OR_PROCESSED, null, null);
            }
        }
        try {
            return assessReserved(batch, inputs, aoiId, aoiCode, minimumDryAcquisitions,
                    pinnedImageId, evaluator, stopRequested, log);
        } finally {
            batch.releaseAoi(aoiId);
        }
    }

    public Assessment assessReserved(InSAR4SMDataBatch batch, BatchInputs inputs,
            long aoiId, String aoiCode, int minimumDryAcquisitions, String pinnedImageId,
            DryEvaluator evaluator, BooleanSupplier stopRequested, Consumer<String> log) throws Exception {
        if (!batch.getActiveAoiIds().contains(aoiId)) {
            throw new IllegalStateException("Candidate must be reserved before screening");
        }
        boolean eligible = false;
        try {
            checkStop(stopRequested);
            String executionId = UUID.randomUUID().toString();
            CoverageAssessment coverage = batchService.assessBatchCoverageReserved(
                    batch, inputs, executionId, aoiId, aoiCode, pinnedImageId, log);
            checkStop(stopRequested);
            if (!coverage.fullyCovered()) {
                return new Assessment(Status.NOT_COVERED, coverage, null);
            }
            SearchAssessment dry = Objects.requireNonNull(evaluator.evaluate(batch, inputs,
                    executionId, aoiId, aoiCode, minimumDryAcquisitions, pinnedImageId,
                    stopRequested, log), "Missing dry assessment.");
            checkStop(stopRequested);
            eligible = dryService.hasEnoughDryAcquisitions(dry.tracks(), minimumDryAcquisitions);
            return new Assessment(eligible ? Status.ELIGIBLE : Status.INSUFFICIENT_DRY,
                    coverage, dry);
        } finally {
            if (!eligible) batch.removeCandidate(aoiId);
        }
    }

    private static void checkStop(BooleanSupplier stopRequested) throws InterruptedException {
        if (Thread.currentThread().isInterrupted() || stopRequested.getAsBoolean()) {
            throw new InterruptedException("Batch coverage screening stopped.");
        }
    }
}
