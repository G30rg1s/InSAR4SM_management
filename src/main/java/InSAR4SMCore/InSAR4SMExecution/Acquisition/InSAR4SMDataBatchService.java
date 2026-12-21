package InSAR4SMCore.InSAR4SMExecution.Acquisition;

import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMContainerResult;
import InSAR4SMCore.InSAR4SMExecution.Configuration.InSAR4SMExecutionConfiguration;
import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMPythonEventParser;
import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMPythonEventParser.PythonEvent;
import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.BooleanSupplier;
import java.util.concurrent.CancellationException;

@Service
public class InSAR4SMDataBatchService {

    private final DEMExecutionService demService;
    private final ERA5ExecutionService era5Service;
    private final SARExecutionService sarService;
    private final InSAR4SMPythonEventParser eventParser;

    private final InSAR4SMLocalBatchReuseService reuse;

    public InSAR4SMDataBatchService(
            DEMExecutionService demService,
            ERA5ExecutionService era5Service,
            SARExecutionService sarService,
            InSAR4SMPythonEventParser eventParser,
            InSAR4SMLocalBatchReuseService reuse) {
        this.reuse = Objects.requireNonNull(reuse);
        this.demService = demService;
        this.era5Service = era5Service;
        this.sarService = sarService;
        this.eventParser = eventParser;
    }

    public record BatchInputs(
            UUID batchId, Instant start, Instant end,
            int marginMeters, int minimumTotalAcquisitions,
            List<String> chipFiles, Instant era5End, double minimumNisarCoveragePercent) {
        public BatchInputs(UUID batchId, Instant start, Instant end, int marginMeters,
                           int minimumTotalAcquisitions, List<String> chipFiles) {
            this(batchId, start, end, marginMeters, minimumTotalAcquisitions, chipFiles, end);
        }
        public BatchInputs(UUID batchId, Instant start, Instant end, int marginMeters,
                           int minimumTotalAcquisitions, List<String> chipFiles, Instant era5End) {
            this(batchId, start, end, marginMeters, minimumTotalAcquisitions, chipFiles, era5End,
                    InSAR4SMExecutionConfiguration.DEFAULT_MINIMUM_NISAR_COVERAGE_PERCENT);
        }
        public BatchInputs {
            Objects.requireNonNull(era5End);
            if (!start.isBefore(era5End) || era5End.isAfter(end)) {
                throw new IllegalArgumentException("Invalid ERA5 period.");
            }
            Objects.requireNonNull(batchId);
            Objects.requireNonNull(start);
            Objects.requireNonNull(end);
            chipFiles = List.copyOf(chipFiles);
            if (!start.isBefore(end) || marginMeters < 125
                    || minimumTotalAcquisitions < 1 || chipFiles.isEmpty()) {
                throw new IllegalArgumentException("Invalid batch inputs.");
            }
            validateCoverageThreshold(minimumNisarCoveragePercent);
        }

        public BatchInputs withMinimumNisarCoveragePercent(double percent) {
            return new BatchInputs(batchId, start, end, marginMeters,
                    minimumTotalAcquisitions, chipFiles, era5End, percent);
        }
    }

    public record CoverageAssessment(
            boolean demCovered, boolean era5Covered, boolean sarCovered,
            PythonEvent demEvent, PythonEvent era5Event, PythonEvent sarEvent) {
        public boolean fullyCovered() {
            return demCovered && era5Covered && sarCovered;
        }
    }

    public record LocalInputs(PythonEvent demEvent, PythonEvent era5Event,
                              PythonEvent sarEvent) {}

    public static final class BatchOperationException extends RuntimeException {
        private final InSAR4SMContainerResult result;
        public BatchOperationException(String operation, InSAR4SMContainerResult result) {
            super("Batch operation failed: " + operation + " (" + result.getOutcome() + ")");
            this.result = result;
        }
        public InSAR4SMContainerResult getResult() { return result; }
    }

    public BatchInputs acquireBatch(
            InSAR4SMDataBatch batch, String executionId, String batchAoiFile,
            Instant start, Instant end, int marginMeters, int minimumTotalAcquisitions,
            String pinnedImageId, UUID authenticationSessionId, Consumer<String> logConsumer) {
        return acquireBatch(batch, executionId, batchAoiFile, start, end, marginMeters,
                minimumTotalAcquisitions, pinnedImageId, authenticationSessionId, logConsumer, () -> false);
    }

    public BatchInputs acquireBatch(
            InSAR4SMDataBatch batch, String executionId, String batchAoiFile,
            Instant start, Instant end, int marginMeters, int minimumTotalAcquisitions,
            String pinnedImageId, UUID authenticationSessionId, Consumer<String> logConsumer,
            BooleanSupplier stop) {
        return acquireBatch(batch, executionId, batchAoiFile, start, end, marginMeters,
                minimumTotalAcquisitions,
                InSAR4SMExecutionConfiguration.DEFAULT_MINIMUM_NISAR_COVERAGE_PERCENT,
                pinnedImageId, authenticationSessionId, logConsumer, stop);
    }

    public BatchInputs acquireBatch(
            InSAR4SMDataBatch batch, String executionId, String batchAoiFile,
            Instant start, Instant end, int marginMeters, int minimumTotalAcquisitions,
            double minimumNisarCoveragePercent,
            String pinnedImageId, UUID authenticationSessionId, Consumer<String> logConsumer) {
        return acquireBatch(batch, executionId, batchAoiFile, start, end, marginMeters,
                minimumTotalAcquisitions, minimumNisarCoveragePercent,
                pinnedImageId, authenticationSessionId, logConsumer, () -> false);
    }

    public BatchInputs acquireBatch(
            InSAR4SMDataBatch batch, String executionId, String batchAoiFile,
            Instant start, Instant end, int marginMeters, int minimumTotalAcquisitions,
            double minimumNisarCoveragePercent,
            String pinnedImageId, UUID authenticationSessionId, Consumer<String> logConsumer,
            BooleanSupplier stop) {
        Objects.requireNonNull(batch);
        Objects.requireNonNull(stop);
        validateCoverageThreshold(minimumNisarCoveragePercent);
        Objects.requireNonNull(logConsumer);
        start = Objects.requireNonNull(start).truncatedTo(ChronoUnit.SECONDS);
        end = Objects.requireNonNull(end).truncatedTo(ChronoUnit.SECONDS);
        if (!start.isBefore(end) || end.isAfter(Instant.now())
                || marginMeters < 125 || minimumTotalAcquisitions < 1) {
            throw new IllegalArgumentException("Invalid batch acquisition parameters.");
        }
        synchronized (batch) {
            UUID id = batch.getBatchId();
            String aoi = batch.getInitialAoiCode();
            batch.markAcquiring();
            batch.setHistoricalPeriod(start, end);
            batch.setDemAvailable(false);
            batch.setEra5Available(false);
            batch.setSarAvailable(false);
            try {
                reuse.releaseCopies(batch);
                var local = reuse.tryReuse(batch, start, end, marginMeters, minimumTotalAcquisitions, stop,
                        candidate -> probe(candidate.withMinimumNisarCoveragePercent(minimumNisarCoveragePercent),
                                executionId, aoi, pinnedImageId, logConsumer, stop));
                if (local.isPresent()) {
                    // Stored archive data is reusable, but its old coverage policy is not.
                    BatchInputs candidate = local.get().inputs()
                            .withMinimumNisarCoveragePercent(minimumNisarCoveragePercent);
                    batch.setHistoricalPeriod(candidate.start(), candidate.end());
                    batch.setDemAvailable(true);
                    batch.setEra5Available(true);
                    batch.setSarAvailable(true);
                    batch.markReady();
                    batch.remember(batch.getInitialAoiId(), candidate, aoi, pinnedImageId, local.get().coverage());
                    return candidate;
                }
                checkStop(stop);
                PythonEvent sar = requireCompleted(sarService.acquireBatch(executionId, id, aoi,
                        batchAoiFile, start, end, marginMeters, minimumTotalAcquisitions,
                        pinnedImageId, authenticationSessionId, logConsumer), "nisar-batch-acquire", id, aoi);
                List<String> chips = readChipFiles(sar, id);
                Instant era5End = resolveEra5End(sar, chips, start, end);
                batch.setSarAvailable(true);
                checkStop(stop);
                requireCompleted(demService.acquireBatch(executionId, id, aoi, batchAoiFile,
                        marginMeters, pinnedImageId, logConsumer), "dem-batch-acquire", id, aoi);
                batch.setDemAvailable(true);
                checkStop(stop);
                requireCompleted(era5Service.acquireBatch(executionId, id, aoi, batchAoiFile,
                        start, era5End, pinnedImageId, authenticationSessionId, logConsumer), "era5-batch-acquire", id, aoi);
                batch.setEra5Available(true);
                batch.markReady();
                return new BatchInputs(id, start, end, marginMeters, minimumTotalAcquisitions,
                        chips, era5End, minimumNisarCoveragePercent);
            } catch (RuntimeException exception) {
                batch.markFailed();
                throw exception;
            }
        }
    }

    public CoverageAssessment assessBatchCoverage(
            InSAR4SMDataBatch batch, BatchInputs inputs, String executionId,
            long aoiId, String aoiCode, String pinnedImageId, Consumer<String> logConsumer) {
        synchronized (batch) {
            return assessBatchCoverageInternal(batch, inputs, executionId, aoiId, aoiCode, pinnedImageId, logConsumer);
        }
    }

    public CoverageAssessment assessBatchCoverageReserved(
            InSAR4SMDataBatch batch, BatchInputs inputs, String executionId,
            long aoiId, String aoiCode, String pinnedImageId, Consumer<String> logConsumer) {
        synchronized (batch) {
            validateActiveBatch(batch, inputs);
            if (!batch.getActiveAoiIds().contains(aoiId)) {
                throw new IllegalStateException("AOI must be reserved for the entire worker lifetime.");
            }
        }
        return assessBatchCoverageInternal(batch, inputs, executionId, aoiId, aoiCode, pinnedImageId, logConsumer);
    }

    private CoverageAssessment assessBatchCoverageInternal(
            InSAR4SMDataBatch batch, BatchInputs inputs, String executionId,
            long aoiId, String aoiCode, String pinnedImageId, Consumer<String> logConsumer) {
        validateActiveBatch(batch, inputs);
        if (aoiId <= 0) throw new IllegalArgumentException("Invalid AOI ID.");
        CoverageAssessment assessment = batch.checked(aoiId, inputs, aoiCode, pinnedImageId);
        if (assessment == null) {
            assessment = probe(inputs, executionId, aoiCode, pinnedImageId, logConsumer, () -> false);
            batch.remember(aoiId, inputs, aoiCode, pinnedImageId, assessment);
        }
        return assessment;
    }

    private static void checkStop(BooleanSupplier stop) {
        if (Thread.currentThread().isInterrupted() || stop.getAsBoolean())
            throw new CancellationException("Batch acquisition stopped");
    }

    private CoverageAssessment probe(BatchInputs inputs, String executionId, String aoiCode,
                                     String pinnedImageId, Consumer<String> logConsumer, BooleanSupplier stop) {
        checkStop(stop);
        UUID id = inputs.batchId();
        PythonEvent dem = requireCompleted(demService.assessBatchCoverage(executionId, id, aoiCode,
                inputs.marginMeters(), pinnedImageId, logConsumer), "dem-batch-coverage", id, aoiCode);
        checkStop(stop);
        PythonEvent era5 = requireCompleted(era5Service.assessBatchCoverage(executionId, id, aoiCode,
                inputs.start(), inputs.era5End(), pinnedImageId, logConsumer), "era5-batch-coverage", id, aoiCode);
        checkStop(stop);
        PythonEvent sar = requireCompleted(sarService.assessBatchCoverage(executionId, id, aoiCode,
                inputs.start(), inputs.end(), inputs.marginMeters(), inputs.minimumTotalAcquisitions(),
                inputs.minimumNisarCoveragePercent(), inputs.chipFiles(),
                pinnedImageId, logConsumer), "nisar-batch-coverage", id, aoiCode);
        return new CoverageAssessment(coverage(dem), coverage(era5),
                nisarCoverage(sar, inputs.minimumNisarCoveragePercent()), dem, era5, sar);
    }

    public LocalInputs prepareFromBatch(
            InSAR4SMDataBatch batch, BatchInputs inputs, String executionId,
            long aoiId, String aoiCode, String pinnedImageId, Consumer<String> logConsumer) {
        synchronized (batch) {
            return prepareFromBatchInternal(batch, inputs, executionId, aoiId, aoiCode, pinnedImageId, logConsumer);
        }
    }

    public LocalInputs prepareFromBatchReserved(
            InSAR4SMDataBatch batch, BatchInputs inputs, String executionId,
            long aoiId, String aoiCode, String pinnedImageId, Consumer<String> logConsumer) {
        synchronized (batch) {
            validateActiveBatch(batch, inputs);
            if (!batch.getActiveAoiIds().contains(aoiId)) {
                throw new IllegalStateException("AOI must be reserved for the entire worker lifetime.");
            }
        }
        return prepareFromBatchInternal(batch, inputs, executionId, aoiId, aoiCode, pinnedImageId, logConsumer);
    }

    private LocalInputs prepareFromBatchInternal(
            InSAR4SMDataBatch batch, BatchInputs inputs, String executionId,
            long aoiId, String aoiCode, String pinnedImageId, Consumer<String> logConsumer) {
        validateActiveBatch(batch, inputs);
        CoverageAssessment assessment = assessBatchCoverageInternal(batch, inputs, executionId,
                aoiId, aoiCode, pinnedImageId, logConsumer);
        if (!assessment.fullyCovered()) {
            throw new IllegalStateException("AOI does not meet the active batch coverage requirements.");
        }
        UUID id = inputs.batchId();
        PythonEvent dem = requireCompleted(demService.executeFromBatch(executionId, id, aoiCode,
                inputs.marginMeters(), pinnedImageId, logConsumer), "dem-batch-local", id, aoiCode);
        String demFile = dem.payload().path("path").asText("");
        if (!demService.getBatchDemFilePath(id).equals(demFile)) {
            throw new IllegalStateException("Unexpected batch DEM path.");
        }
        PythonEvent era5 = requireCompleted(era5Service.executeFromBatch(executionId, id, aoiCode,
                inputs.start(), inputs.era5End(), pinnedImageId, logConsumer), "era5-batch-local", id, aoiCode);
        PythonEvent sar = requireCompleted(sarService.executeFromBatch(executionId, id, aoiCode,
                inputs.start(), inputs.end(), inputs.marginMeters(), inputs.minimumTotalAcquisitions(),
                inputs.minimumNisarCoveragePercent(), inputs.chipFiles(), demFile,
                pinnedImageId, logConsumer), "nisar-batch-local", id, aoiCode);
        requireReportedCoverageThreshold(sar, inputs.minimumNisarCoveragePercent());
        // Local input preparation is also used during dry-acquisition screening.
        // The scheduler marks the batch PROCESSING only when dispatching actual processing.
        return new LocalInputs(dem, era5, sar);
    }

    private void validateActiveBatch(InSAR4SMDataBatch batch, BatchInputs inputs) {
        Objects.requireNonNull(inputs);
        if (!batch.isReady() || !batch.getBatchId().equals(inputs.batchId())
                || !inputs.start().equals(batch.getHistoricalStart())
                || !inputs.end().equals(batch.getHistoricalEnd())) {
            throw new IllegalStateException("Batch inputs do not match the active batch.");
        }
    }

    private PythonEvent requireCompleted(InSAR4SMContainerResult result, String operation,
                                         UUID batchId, String aoiCode) {
        Objects.requireNonNull(result);
        if (!result.isSuccessful()) throw new BatchOperationException(operation, result);
        return eventParser.findBatchTerminalEvent(result.getStandardOutput(), operation,
                        batchId.toString(), aoiCode)
                .filter(PythonEvent::isCompleted)
                .orElseThrow(() -> new IllegalStateException("Missing valid terminal event: " + operation));
    }

    private boolean coverage(PythonEvent event) {
        return event.coverageAssessment().orElseThrow(() ->
                new IllegalStateException("Missing explicit batch coverage assessment."));
    }

    private static void validateCoverageThreshold(double percent) {
        if (!InSAR4SMExecutionConfiguration.isValidMinimumNisarCoveragePercent(percent)) {
            throw new IllegalArgumentException("Minimum NISAR AOI coverage must be a number in (0, 100].");
        }
    }

    private static void requireReportedCoverageThreshold(PythonEvent event, double expected) {
        JsonNode threshold = event.payload().path("minimumCoveragePercent");
        if (!threshold.isNumber() || Double.compare(threshold.doubleValue(), expected) != 0) {
            throw new IllegalStateException("NISAR result does not report the requested coverage threshold.");
        }
    }

    private boolean nisarCoverage(PythonEvent event, double minimumPercent) {
        requireReportedCoverageThreshold(event, minimumPercent);
        JsonNode actual = event.payload().path("aoiCoveragePercent");
        JsonNode eligible = event.payload().path("meetsCoverageThreshold");
        double percent = actual.doubleValue();
        boolean covered = coverage(event);
        if (!actual.isNumber() || !Double.isFinite(percent) || percent < 0 || percent > 100
                || !eligible.isBoolean() || eligible.booleanValue() != covered
                || covered != (percent >= minimumPercent)) {
            throw new IllegalStateException("Inconsistent NISAR AOI coverage assessment.");
        }
        return covered;
    }

    // Keep the entire last UTC acquisition day for the representative orbit hour.
    // Python retains its existing precipitation lookback at the start of the period.
    private Instant resolveEra5End(PythonEvent event, List<String> files,
                                   Instant start, Instant end) {
        JsonNode chips = event.payload().path("chips");
        if (!chips.isArray() || chips.size() != files.size()) {
            throw new IllegalStateException("Missing NISAR acquisition metadata.");
        }
        java.util.Set<String> remaining = new java.util.HashSet<>(files);
        Instant latest = start;
        for (JsonNode chip : chips) {
            if (!remaining.remove(chip.path("path").asText())
                    || !"HH".equals(chip.path("polarization").asText())) {
                throw new IllegalStateException("Unexpected NISAR chip metadata.");
            }
            String raw = chip.path("acquisitionDate").asText().replace(' ', 'T');
            Instant date;
            try {
                date = java.time.OffsetDateTime.parse(raw).toInstant();
            } catch (java.time.format.DateTimeParseException ex) {
                date = java.time.LocalDateTime.parse(raw).toInstant(java.time.ZoneOffset.UTC);
            }
            if (date.isBefore(start) || date.isAfter(end)) {
                throw new IllegalStateException("NISAR acquisition outside requested period.");
            }
            if (date.isAfter(latest)) latest = date;
        }
        Instant dayEnd = latest.atZone(java.time.ZoneOffset.UTC).toLocalDate()
                .plusDays(1).atStartOfDay().toInstant(java.time.ZoneOffset.UTC).minusSeconds(1);
        return dayEnd.isBefore(end) ? dayEnd : end;
    }

    private List<String> readChipFiles(PythonEvent event, UUID id) {
        JsonNode files = event.payload().path("chipFiles");
        JsonNode count = event.payload().path("chipCount");
        if (!files.isArray() || files.isEmpty() || !count.isIntegralNumber()
                || count.asLong() != files.size()) {
            throw new IllegalStateException("Missing or inconsistent batch chip metadata.");
        }
        java.nio.file.Path root = java.nio.file.Path.of(sarService.getBatchChipDirectoryPath(id));
        LinkedHashSet<String> unique = new LinkedHashSet<>();
        for (JsonNode file : files) {
            if (!file.isTextual()) throw new IllegalStateException("Invalid chip path.");
            String value = file.textValue();
            java.nio.file.Path path = java.nio.file.Path.of(value);
            if (!path.isAbsolute() || !path.equals(path.normalize()) || !path.startsWith(root)
                    || !value.endsWith(".npz") || !unique.add(value)) {
                throw new IllegalStateException("Invalid or duplicate batch chip path.");
            }
        }
        return List.copyOf(unique);
    }
}
