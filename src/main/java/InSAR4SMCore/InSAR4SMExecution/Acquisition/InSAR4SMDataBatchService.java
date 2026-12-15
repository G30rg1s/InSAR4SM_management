package InSAR4SMCore.InSAR4SMExecution.Acquisition;

import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMContainerResult;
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

@Service
public class InSAR4SMDataBatchService {

    private final DEMExecutionService demService;
    private final ERA5ExecutionService era5Service;
    private final SARExecutionService sarService;
    private final InSAR4SMPythonEventParser eventParser;

    public InSAR4SMDataBatchService(
            DEMExecutionService demService,
            ERA5ExecutionService era5Service,
            SARExecutionService sarService,
            InSAR4SMPythonEventParser eventParser) {
        this.demService = demService;
        this.era5Service = era5Service;
        this.sarService = sarService;
        this.eventParser = eventParser;
    }

    public record BatchInputs(
            UUID batchId, Instant start, Instant end,
            int marginMeters, int minimumTotalAcquisitions,
            List<String> chipFiles) {
        public BatchInputs {
            Objects.requireNonNull(batchId);
            Objects.requireNonNull(start);
            Objects.requireNonNull(end);
            chipFiles = List.copyOf(chipFiles);
            if (!start.isBefore(end) || marginMeters < 125
                    || minimumTotalAcquisitions < 1 || chipFiles.isEmpty()) {
                throw new IllegalArgumentException("Invalid batch inputs.");
            }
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
        Objects.requireNonNull(batch);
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
            PythonEvent sar = requireCompleted(sarService.acquireBatch(executionId, id, aoi,
                    batchAoiFile, start, end, marginMeters, minimumTotalAcquisitions,
                    pinnedImageId, authenticationSessionId, logConsumer), "nisar-batch-acquire", id, aoi);
            List<String> chips = readChipFiles(sar, id);
            batch.setSarAvailable(true);
            requireCompleted(demService.acquireBatch(executionId, id, aoi, batchAoiFile,
                    marginMeters, pinnedImageId, logConsumer), "dem-batch-acquire", id, aoi);
            batch.setDemAvailable(true);
            requireCompleted(era5Service.acquireBatch(executionId, id, aoi, batchAoiFile,
                    start, end, pinnedImageId, authenticationSessionId, logConsumer), "era5-batch-acquire", id, aoi);
            batch.setEra5Available(true);
            batch.markReady();
            return new BatchInputs(id, start, end, marginMeters, minimumTotalAcquisitions, chips);
        }
    }

    public CoverageAssessment assessBatchCoverage(
            InSAR4SMDataBatch batch, BatchInputs inputs, String executionId,
            long aoiId, String aoiCode, String pinnedImageId, Consumer<String> logConsumer) {
        synchronized (batch) {
            validateActiveBatch(batch, inputs);
            if (aoiId <= 0) throw new IllegalArgumentException("Invalid AOI ID.");
            UUID id = inputs.batchId();
            PythonEvent dem = requireCompleted(demService.assessBatchCoverage(executionId, id, aoiCode,
                    inputs.marginMeters(), pinnedImageId, logConsumer), "dem-batch-coverage", id, aoiCode);
            PythonEvent era5 = requireCompleted(era5Service.assessBatchCoverage(executionId, id, aoiCode,
                    inputs.start(), inputs.end(), pinnedImageId, logConsumer), "era5-batch-coverage", id, aoiCode);
            PythonEvent sar = requireCompleted(sarService.assessBatchCoverage(executionId, id, aoiCode,
                    inputs.start(), inputs.end(), inputs.marginMeters(), inputs.minimumTotalAcquisitions(),
                    inputs.chipFiles(), pinnedImageId, logConsumer), "nisar-batch-coverage", id, aoiCode);
            CoverageAssessment assessment = new CoverageAssessment(coverage(dem), coverage(era5),
                    coverage(sar), dem, era5, sar);
            if (assessment.fullyCovered()) batch.markFullyCovered(aoiId);
            else batch.removeCandidate(aoiId);
            return assessment;
        }
    }

    public LocalInputs prepareFromBatch(
            InSAR4SMDataBatch batch, BatchInputs inputs, String executionId,
            long aoiId, String aoiCode, String pinnedImageId, Consumer<String> logConsumer) {
        synchronized (batch) {
            validateActiveBatch(batch, inputs);
            CoverageAssessment assessment = assessBatchCoverage(batch, inputs, executionId,
                    aoiId, aoiCode, pinnedImageId, logConsumer);
            if (!assessment.fullyCovered()) {
                throw new IllegalStateException("AOI is not fully covered by the active batch.");
            }
            UUID id = inputs.batchId();
            PythonEvent dem = requireCompleted(demService.executeFromBatch(executionId, id, aoiCode,
                    inputs.marginMeters(), pinnedImageId, logConsumer), "dem-batch-local", id, aoiCode);
            String demFile = dem.payload().path("path").asText("");
            if (!demService.getBatchDemFilePath(id).equals(demFile)) {
                throw new IllegalStateException("Unexpected batch DEM path.");
            }
            PythonEvent era5 = requireCompleted(era5Service.executeFromBatch(executionId, id, aoiCode,
                    inputs.start(), inputs.end(), pinnedImageId, logConsumer), "era5-batch-local", id, aoiCode);
            PythonEvent sar = requireCompleted(sarService.executeFromBatch(executionId, id, aoiCode,
                    inputs.start(), inputs.end(), inputs.marginMeters(), inputs.minimumTotalAcquisitions(),
                    inputs.chipFiles(), demFile, pinnedImageId, logConsumer), "nisar-batch-local", id, aoiCode);
            batch.markProcessing();
            return new LocalInputs(dem, era5, sar);
        }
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
