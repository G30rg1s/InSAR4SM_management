package InSAR4SMCore.InSAR4SMExecution.Processing;

import InSAR4SMCore.InSAR4SMExecution.Acquisition
        .DryAcquisitionSearchService.DryAcquisitionSearchResult;
import InSAR4SMCore.InSAR4SMExecution.Acquisition
        .DryAcquisitionSearchService.TrackAssessment;
import InSAR4SMCore.InSAR4SMExecution.Communication
        .InSAR4SMContainerConfiguration;
import InSAR4SMCore.InSAR4SMExecution.Communication
        .InSAR4SMContainerResult;
import InSAR4SMCore.InSAR4SMExecution.Communication
        .InSAR4SMContainerService;
import InSAR4SMCore.InSAR4SMExecution.Configuration
        .InSAR4SMExecutionConfiguration.SatelliteMission;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.JsonNode;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.HashSet;
import java.util.Set;
import java.nio.file.LinkOption;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;

@Service
public class InSAR4SMProcessingService {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(
                    InSAR4SMProcessingService.class
            );

    private static final int MANIFEST_VERSION = 1;

    private final InSAR4SMContainerService containerService;

    private final InSAR4SMContainerConfiguration configuration;

    private final ObjectMapper objectMapper;

    private final Path sharedDataDirectory;

    // Registration of active attempts is the only synchronized operation in
    // this service. Different AOIs execute and validate concurrently.
    private final Map<String, String> activeProcessing = new LinkedHashMap<>();

    @Value("${insar4sm.execution.algorithm-version:java-service-integration-v1}")
    private String algorithmVersion = "java-service-integration-v1";

    public record ProcessingRun(InSAR4SMContainerResult containerResult,
                                String resultManifestRelativePath,
                                JsonNode resultManifest) {}

    public InSAR4SMProcessingService(
            InSAR4SMContainerService containerService,
            InSAR4SMContainerConfiguration configuration,
            ObjectMapper objectMapper,

            @Value("${insar4sm.execution.management-data-directory:data}")
            String sharedDataDirectory) {

        this.containerService = containerService;

        this.configuration = configuration;

        this.objectMapper = objectMapper;

        this.sharedDataDirectory =
                Path.of(sharedDataDirectory)
                        .toAbsolutePath()
                        .normalize();
    }

    public InSAR4SMContainerResult execute(
            DryAcquisitionSearchResult drySearchResult,
            String pinnedImageId,
            Consumer<String> logConsumer) {

        Objects.requireNonNull(
                drySearchResult,
                "Dry acquisition search result is required."
        );

        return execute(
                drySearchResult.executionId(),
                drySearchResult,
                pinnedImageId,
                logConsumer
        );
    }

    public InSAR4SMContainerResult execute(
            String executionId,
            DryAcquisitionSearchResult drySearchResult,
            String pinnedImageId,
            Consumer<String> logConsumer) {

        return executeWithManifest(executionId, drySearchResult, pinnedImageId,
                logConsumer).containerResult();
    }

    public ProcessingRun executeWithManifest(
            String executionId,
            DryAcquisitionSearchResult drySearchResult,
            String pinnedImageId,
            Consumer<String> logConsumer) {

        return executeWithManifest(executionId, drySearchResult, null,
                pinnedImageId, logConsumer);
    }

    public ProcessingRun executeWithManifest(
            String executionId,
            DryAcquisitionSearchResult drySearchResult,
            UUID batchId,
            String pinnedImageId,
            Consumer<String> logConsumer) {

        validateExecutionId(executionId);
        validateDrySearchResult(drySearchResult);
        validateBatchInputs(drySearchResult, batchId);
        if (!executionId.equals(drySearchResult.executionId())) {
            throw new IllegalArgumentException("Execution ID mismatch.");
        }

        Objects.requireNonNull(
                logConsumer,
                "Log consumer is required."
        );

        if (pinnedImageId == null
                || pinnedImageId.isBlank()) {

            throw new IllegalArgumentException(
                    "A pinned Python image ID is required."
            );
        }

        String aoiCode = drySearchResult.aoiCode();
        reserveProcessing(executionId, aoiCode);
        try {
            return executeReserved(executionId, drySearchResult, batchId,
                    pinnedImageId, logConsumer);
        } finally {
            releaseProcessing(executionId, aoiCode);
        }
    }

    private void reserveProcessing(String executionId, String aoiCode) {
        synchronized (activeProcessing) {
            if (activeProcessing.containsKey(executionId)) {
                throw new IllegalStateException("Processing execution is already active.");
            }
            if (activeProcessing.containsValue(aoiCode)) {
                throw new IllegalStateException("Processing is already active for this AOI.");
            }
            activeProcessing.put(executionId, aoiCode);
        }
    }

    private void releaseProcessing(String executionId, String aoiCode) {
        synchronized (activeProcessing) {
            activeProcessing.remove(executionId, aoiCode);
        }
    }

    private ProcessingRun executeReserved(
            String executionId,
            DryAcquisitionSearchResult drySearchResult,
            UUID batchId,
            String pinnedImageId,
            Consumer<String> logConsumer) {

        String aoiCode =
                drySearchResult.aoiCode();

        String sensor =
                resolvePythonSensor(
                        drySearchResult.satelliteMission()
                );

        Instant requestedAt = Instant.now();

        String processingAttemptId =
                UUID.randomUUID().toString();

        String relativeWorkspace =
                (batchId == null ? "processing/" : "processing/batches/" + batchId + "/")
                        + aoiCode
                        + "/"
                        + sensor
                        + "/"
                        + executionId
                        + "/"
                        + processingAttemptId;

        String relativeResultsDirectory =
                "results/"
                        + aoiCode
                        + "/"
                        + sensor
                        + "/"
                        + executionId
                        + "/"
                        + processingAttemptId;

        String relativeManifestPath =
                relativeWorkspace
                        + "/processing-request.json";

        String relativeResultManifestPath =
                relativeWorkspace
                        + "/processing-result.json";

        Path localWorkspace =
                resolveSharedPath(
                        relativeWorkspace
                );

        Path localResultsDirectory =
                resolveSharedPath(
                        relativeResultsDirectory
                );

        Path localManifestPath =
                resolveSharedPath(
                        relativeManifestPath
                );

        Map<String, Object> manifest;
        try {

            // Each attempt owns its own workspace and results directory.
            // Never reopen an existing attempt directory or overwrite retained
            // output, even in the event of an attempt ID collision.
            Files.createDirectories(localWorkspace.getParent());
            Files.createDirectory(localWorkspace);
            Files.createDirectories(localResultsDirectory.getParent());
            Files.createDirectory(localResultsDirectory);

            manifest =
                    createManifest(
                            executionId,
                            processingAttemptId,
                            drySearchResult,
                            pinnedImageId,
                            requestedAt,
                            relativeResultsDirectory,
                            relativeResultManifestPath,
                            batchId
                    );

            writeManifest(
                    localManifestPath,
                    manifest
            );

        } catch (IOException exception) {

            LOGGER.error(
                    "Could not prepare processing manifest "
                            + "for execution {} at {}.",
                    executionId,
                    Instant.now()
            );

            throw new IllegalStateException(
                    "Could not prepare processing manifest.",
                    exception
            );
        }

        String pythonManifestPath =
                configuration.getContainerDataDirectory()
                        + "/"
                        + relativeManifestPath;

        List<String> arguments = List.of(
                "process",
                "--manifest",
                pythonManifestPath
        );

        LOGGER.info(
                "InSAR4SM processing requested for AOI {} "
                        + "using {} at {}. "
                        + "Target date: {}. "
                        + "Historical period: {} to {}. "
                        + "Execution ID: {}. "
                        + "Processing attempt: {}.",
                aoiCode,
                drySearchResult.satelliteMission(),
                requestedAt,
                drySearchResult.targetDate(),
                drySearchResult
                        .finalSearchWindow()
                        .startDate(),
                drySearchResult
                        .finalSearchWindow()
                        .endDate(),
                executionId,
                processingAttemptId
        );

        InSAR4SMContainerResult result =
                containerService.execute(
                        executionId,
                        arguments,
                        pinnedImageId,
                        logConsumer
                );

        if (!executionId.equals(result.getExecutionId())) {
            // Do not expose another worker's result to this AOI.
            throw new IllegalStateException("Processing container execution ID mismatch.");
        }

        if (result.isSuccessful()) {
            if (!pinnedImageId.equals(result.getImageId())) {
                return new ProcessingRun(createFailedResult(result, "Pinned image mismatch."), null, null);
            }

            Path localResultManifestPath =
                    resolveSharedPath(
                            relativeResultManifestPath
                    );

            try {
                JsonNode validatedManifest = validateResultManifest(
                        localResultManifestPath, manifest, drySearchResult,
                        relativeResultsDirectory);
                return new ProcessingRun(result, relativeResultManifestPath,
                        validatedManifest);
            } catch (Exception exception) {
                LOGGER.warn("Processing result validation failed for execution {}: {}",
                        executionId, exception.getClass().getSimpleName());
                return new ProcessingRun(createFailedResult(result,
                        "Processing result manifest or output validation failed."),
                        null, null);
            }

        } else if (result.isCancelled()) {

            LOGGER.info(
                    "InSAR4SM processing cancelled "
                            + "for AOI {} at {}.",
                    aoiCode,
                    result.getCompletedAt()
            );

        } else {

            LOGGER.warn(
                    "InSAR4SM processing failed "
                            + "for AOI {} at {}. Exit code: {}.",
                    aoiCode,
                    result.getCompletedAt(),
                    result.getExitCode()
            );
        }

        return new ProcessingRun(result, null, null);
    }

    private Map<String, Object> createManifest(
            String executionId,
            String processingAttemptId,
            DryAcquisitionSearchResult drySearchResult,
            String pinnedImageId,
            Instant requestedAt,
            String relativeResultsDirectory,
            String relativeResultManifestPath,
            UUID batchId) {

        String aoiCode =
                drySearchResult.aoiCode();

        String dataDirectory =
                configuration.getContainerDataDirectory();

        List<Map<String, Object>> tracks =
                new ArrayList<>();

        for (TrackAssessment track :
                drySearchResult.getEligibleTracks()) {

            Map<String, Object> trackData =
                    new LinkedHashMap<>();

            trackData.put(
                    "trackId",
                    track.trackId()
            );

            trackData.put(
                    "sarAcquisitionDates",
                    track.sarAcquisitionDates()
                            .stream()
                            .map(Instant::toString)
                            .toList()
            );

            trackData.put(
                    "dryAcquisitionDates",
                    track.dryAcquisitionDates()
                            .stream()
                            .map(Instant::toString)
                            .toList()
            );

            trackData.put(
                    "totalAcquisitionCount",
                    track.getTotalAcquisitionCount()
            );

            trackData.put(
                    "dryAcquisitionCount",
                    track.getDryAcquisitionCount()
            );

            trackData.put("stackFile", Objects.requireNonNull(track.stackFile(),
                    "Exact SAR input is required."));
            trackData.put("meteoFile", Objects.requireNonNull(track.meteoFile(),
                    "Exact ERA5 input is required."));
            tracks.add(trackData);
        }

        Map<String, Object> manifest =
                new LinkedHashMap<>();

        manifest.put(
                "manifestVersion",
                MANIFEST_VERSION
        );

        manifest.put(
                "executionId",
                executionId
        );

        manifest.put(
                "processingAttemptId",
                processingAttemptId
        );

        manifest.put(
                "aoiCode",
                aoiCode
        );

        manifest.put(
                "satelliteMission",
                drySearchResult
                        .satelliteMission()
                        .name()
        );

        manifest.put(
                "sensor",
                resolvePythonSensor(
                        drySearchResult.satelliteMission()
                )
        );

        manifest.put(
                "targetDate",
                drySearchResult
                        .targetDate()
                        .toString()
        );

        manifest.put(
                "historicalStartDate",
                drySearchResult
                        .finalSearchWindow()
                        .startDate()
                        .toString()
        );

        manifest.put(
                "historicalEndDate",
                drySearchResult
                        .finalSearchWindow()
                        .endDate()
                        .toString()
        );

        manifest.put(
                "minimumDryAcquisitions",
                drySearchResult.minimumDryAcquisitions()
        );

        manifest.put(
                "retainAllEligibleDryAcquisitions",
                true
        );

        manifest.put(
                "drySearchAttemptCount",
                drySearchResult.getAttemptCount()
        );

        manifest.put(
                "drySearchStartedAt",
                drySearchResult.startedAt().toString()
        );

        manifest.put(
                "drySearchCompletedAt",
                drySearchResult.completedAt().toString()
        );

        manifest.put(
                "processingRequestedAt",
                requestedAt.toString()
        );

        manifest.put(
                "imageId",
                pinnedImageId
        );

        manifest.put("algorithmVersion", algorithmVersion);

        manifest.put(
                "aoiFile",
                configuration.getAoiDirectory()
                        + "/"
                        + aoiCode
                        + "/aoi.geojson"
        );

        manifest.put(
                "demFile",
                batchId == null
                        ? configuration.getDemDirectory() + "/" + aoiCode + "/dem.tif"
                        : configuration.getDemBatchesDirectory() + "/" + batchId + "/dem.tif"
        );

        manifest.put(
                "sandFile",
                configuration.getSoilGridsDirectory()
                        + "/"
                        + aoiCode
                        + "/sand.tif"
        );

        manifest.put(
                "clayFile",
                configuration.getSoilGridsDirectory()
                        + "/"
                        + aoiCode
                        + "/clay.tif"
        );

        manifest.put(
                "era5Directory",
                batchId == null
                        ? configuration.getEra5Directory() + "/" + aoiCode
                        : configuration.getEra5BatchesDirectory() + "/" + batchId
        );

        manifest.put(
                "sarDirectory",
                configuration.getSarDirectory()
                        + "/"
                        + aoiCode
                        + "/"
                        + resolvePythonSensor(
                        drySearchResult
                                .satelliteMission()
                )
        );

        manifest.put(
                "resultsDirectory",
                dataDirectory
                        + "/"
                        + relativeResultsDirectory
        );

        manifest.put(
                "resultManifest",
                dataDirectory
                        + "/"
                        + relativeResultManifestPath
        );

        manifest.put(
                "tracks",
                tracks
        );

        return manifest;
    }

    private JsonNode validateResultManifest(
            Path path, Map<String, Object> request,
            DryAcquisitionSearchResult search, String resultsDirectory)
            throws Exception {

        requireRegularFile(path);
        JsonNode result = objectMapper.readTree(path.toFile());
        if (result == null || !result.isObject()) {
            throw new IllegalStateException("Invalid result manifest.");
        }
        for (String key : List.of("manifestVersion", "executionId",
                "processingAttemptId", "aoiCode", "satelliteMission", "sensor",
                "targetDate", "historicalStartDate", "historicalEndDate",
                "minimumDryAcquisitions", "imageId", "algorithmVersion")) {
            if (!objectMapper.valueToTree(request.get(key)).equals(result.path(key))) {
                throw new IllegalStateException("Result identity mismatch: " + key);
            }
        }
        if (!"COMPLETED".equals(result.path("status").asText())
                || !Instant.parse(result.path("requestedAt").asText()).equals(
                Instant.parse(request.get("processingRequestedAt").toString()))) {
            throw new IllegalStateException("Invalid processing completion.");
        }
        Instant started = Instant.parse(result.path("startedAt").asText());
        Instant completed = Instant.parse(result.path("completedAt").asText());
        Instant validated = Instant.parse(result.path("validatedAt").asText());
        if (completed.isBefore(started) || validated.isBefore(completed)) {
            throw new IllegalStateException("Invalid processing timestamps.");
        }
        Map<String, TrackAssessment> expected = new LinkedHashMap<>();
        for (TrackAssessment track : search.getEligibleTracks()) {
            if (expected.put(track.trackId(), track) != null) {
                throw new IllegalStateException("Duplicate requested track.");
            }
        }
        JsonNode tracks = result.path("trackResults");
        if (!tracks.isArray() || tracks.size() != expected.size()) {
            throw new IllegalStateException("Incomplete track results.");
        }
        Set<String> outputPaths = new HashSet<>();
        for (JsonNode track : tracks) {
            String id = track.path("trackId").asText();
            TrackAssessment assessment = expected.remove(id);
            if (assessment == null || !"COMPLETED".equals(track.path("status").asText())
                    || !readDates(track.path("sarAcquisitionDates")).equals(
                    new HashSet<>(assessment.sarAcquisitionDates()))
                    || !readDates(track.path("dryAcquisitionDates")).equals(
                    new HashSet<>(assessment.dryAcquisitionDates()))) {
                throw new IllegalStateException("Unexpected track result.");
            }
            Set<Instant> dates = readDates(track.path("resultAcquisitionDates"));
            if (dates.isEmpty() || !assessment.sarAcquisitionDates().containsAll(dates)) {
                throw new IllegalStateException("Invalid result acquisition dates.");
            }
            JsonNode files = track.path("outputFiles");
            if (!files.isArray() || files.size() != dates.size()) {
                throw new IllegalStateException("Incomplete output files.");
            }
            for (JsonNode file : files) {
                if (!id.equals(file.path("trackId").asText())
                        || !"SOIL_MOISTURE".equals(file.path("outputType").asText())
                        || !"JSON".equals(file.path("outputFormat").asText())
                        || !dates.remove(Instant.parse(file.path("acquisitionDate").asText()))) {
                    throw new IllegalStateException("Invalid output identity.");
                }
                validateOutput(file, resultsDirectory, outputPaths);
            }
        }
        JsonNode additional = result.path("additionalOutputFiles");
        if (!additional.isArray()) {
            throw new IllegalStateException("Invalid additional outputs.");
        }
        for (JsonNode file : additional) {
            validateOutput(file, resultsDirectory, outputPaths);
        }
        return result;
    }

    private Set<Instant> readDates(JsonNode node) {
        if (!node.isArray()) {
            throw new IllegalStateException("Acquisition date array required.");
        }
        Set<Instant> dates = new HashSet<>();
        for (JsonNode value : node) {
            if (!value.isTextual() || !dates.add(Instant.parse(value.asText()))) {
                throw new IllegalStateException("Invalid or duplicate acquisition date.");
            }
        }
        return dates;
    }

    private void validateOutput(JsonNode file, String directory, Set<String> paths)
            throws Exception {
        String relative = file.path("relativePath").asText();
        Path local = resolveSharedPath(relative);
        if (!local.startsWith(resolveSharedPath(directory))
                || !paths.add(local.toString())
                || !file.path("validated").isBoolean()
                || !file.path("validated").asBoolean()) {
            throw new IllegalStateException("Invalid output path or validation status.");
        }
        requireRegularFile(local);
        JsonNode sizeNode = file.path("sizeBytes");
        long size = sizeNode.asLong(-1);
        if (!sizeNode.isIntegralNumber() || !sizeNode.canConvertToLong()
                || size <= 0 || Files.size(local) != size) {
            throw new IllegalStateException("Output size mismatch.");
        }
        String checksum = file.path("checksum").asText();
        if (!checksum.matches("[a-fA-F0-9]{64}")) {
            throw new IllegalStateException("Invalid output checksum.");
        }
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        try (var stream = Files.newInputStream(local, LinkOption.NOFOLLOW_LINKS)) {
            byte[] buffer = new byte[65536];
            int count;
            while ((count = stream.read(buffer)) != -1) {
                digest.update(buffer, 0, count);
            }
        }
        if (!checksum.equalsIgnoreCase(HexFormat.of().formatHex(digest.digest()))
                || Files.size(local) != size) {
            throw new IllegalStateException("Output checksum mismatch.");
        }
    }

    private void requireRegularFile(Path path) throws IOException {
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
                || !path.toRealPath().startsWith(sharedDataDirectory.toRealPath())) {
            throw new IllegalStateException("Invalid shared file.");
        }
    }

    private void writeManifest(
            Path manifestPath,
            Map<String, Object> manifest)
            throws IOException {

        Path temporaryPath =
                Files.createTempFile(
                        manifestPath.getParent(),
                        "processing-request-",
                        ".tmp"
                );

        try {

            objectMapper
                    .writerWithDefaultPrettyPrinter()
                    .writeValue(
                            temporaryPath.toFile(),
                            manifest
                    );

            try {

                Files.move(
                        temporaryPath,
                        manifestPath,
                        StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING
                );

            } catch (
                    AtomicMoveNotSupportedException exception) {

                Files.move(
                        temporaryPath,
                        manifestPath,
                        StandardCopyOption.REPLACE_EXISTING
                );
            }

        } finally {

            Files.deleteIfExists(
                    temporaryPath
            );
        }
    }

    private InSAR4SMContainerResult createFailedResult(
            InSAR4SMContainerResult original,
            String errorMessage) {

        return new InSAR4SMContainerResult(
                original.getExecutionId(),
                original.getContainerId(),
                original.getContainerName(),
                original.getImageReference(),
                original.getImageId(),
                original.getCommand(),

                InSAR4SMContainerResult
                        .ExecutionStatus.FAILED,

                original.getExitCode(),
                original.getCreatedAt(),
                original.getStartedAt(),
                original.getCompletedAt(),
                original.getStandardOutput(),
                original.getStandardError(),
                errorMessage
        );
    }

    public String resolvePythonSensor(
            SatelliteMission satelliteMission) {

        if (satelliteMission != SatelliteMission.NISAR) {
            throw new IllegalArgumentException("Only NISAR is supported.");
        }
        return configuration.getSupportedSensor();
    }

    private void validateBatchInputs(DryAcquisitionSearchResult search, UUID batchId) {
        Path sarRoot = Path.of(configuration.getSarDirectory(), search.aoiCode(), "NISAR");
        Path meteoRoot = batchId == null
                ? Path.of(configuration.getEra5Directory(), search.aoiCode())
                : Path.of(configuration.getEra5BatchesDirectory(), batchId.toString());
        for (TrackAssessment track : search.getEligibleTracks()) {
            Path stack = Path.of(Objects.requireNonNull(track.stackFile()).path());
            Path meteo = Path.of(Objects.requireNonNull(track.meteoFile()).path());
            if (!stack.equals(stack.normalize()) || !meteo.equals(meteo.normalize())
                    || !stack.startsWith(sarRoot) || stack.equals(sarRoot)
                    || !meteo.startsWith(meteoRoot) || meteo.equals(meteoRoot)) {
                throw new IllegalArgumentException("Input outside expected dataset directory.");
            }
            Path relative = sarRoot.relativize(stack);
            if (batchId != null) {
                if (relative.getNameCount() < 2
                        || !relative.getName(0).toString().endsWith("_batch_" + batchId)
                        || !meteo.equals(meteoRoot.resolve("ERA5/merged_ERA5.nc"))) {
                    throw new IllegalArgumentException("Input outside active batch.");
                }
            } else if (relative.getName(0).toString().contains("_batch_")) {
                throw new IllegalArgumentException("Batch ID required for batch inputs.");
            }
        }
    }

    public boolean cancelExecution(
            String executionId) {

        return containerService.cancelExecution(
                executionId
        );
    }

    public boolean isExecutionActive(
            String executionId) {

        return containerService.isExecutionActive(
                executionId
        );
    }

    private Path resolveSharedPath(
            String relativePath) {

        Path suppliedPath =
                Path.of(relativePath);

        if (suppliedPath.isAbsolute()) {

            throw new IllegalArgumentException(
                    "Shared path must be relative."
            );
        }

        Path resolvedPath =
                sharedDataDirectory
                        .resolve(suppliedPath)
                        .normalize();

        if (!resolvedPath.startsWith(
                sharedDataDirectory)

                || resolvedPath.equals(
                sharedDataDirectory)) {

            throw new IllegalArgumentException(
                    "Invalid shared storage path."
            );
        }

        Path current = sharedDataDirectory;
        for (Path component : sharedDataDirectory.relativize(resolvedPath)) {
            current = current.resolve(component);
            if (Files.isSymbolicLink(current)) {
                throw new IllegalArgumentException("Symbolic links are not allowed in shared paths.");
            }
        }
        return resolvedPath;
    }

    private void validateExecutionId(
            String executionId) {

        if (executionId == null
                || !executionId.matches(
                "[a-zA-Z0-9][a-zA-Z0-9_-]{0,100}"
        )) {

            throw new IllegalArgumentException(
                    "Invalid execution ID."
            );
        }
    }

    private void validateDrySearchResult(
            DryAcquisitionSearchResult drySearchResult) {

        Objects.requireNonNull(
                drySearchResult,
                "Dry acquisition search result is required."
        );

        if (!drySearchResult.isSuccessful()) {

            throw new IllegalStateException(
                    "Dry acquisition search "
                            + "has not completed successfully."
            );
        }

        if (drySearchResult.aoiCode() == null
                || !drySearchResult.aoiCode()
                .matches("AOI-\\d+-\\d+")) {

            throw new IllegalArgumentException(
                    "Invalid AOI code."
            );
        }

        if (drySearchResult.satelliteMission() != SatelliteMission.NISAR) {
            throw new IllegalArgumentException("Only NISAR is supported.");
        }

        Objects.requireNonNull(
                drySearchResult.targetDate(),
                "Target date is required."
        );

        Objects.requireNonNull(
                drySearchResult.finalSearchWindow(),
                "Final search window is required."
        );

        int minimum =
                drySearchResult.minimumDryAcquisitions();

        if (minimum < 2 || minimum > 5) {

            throw new IllegalArgumentException(
                    "Minimum dry acquisitions "
                            + "must be between 2 and 5."
            );
        }

        if (drySearchResult.getEligibleTracks().size() != 1) {
            throw new IllegalStateException(
                    "Individual processing requires exactly one eligible SAR track."
            );
        }

        for (TrackAssessment track :
                drySearchResult.getEligibleTracks()) {

            if (!track.meetsMinimum(minimum)) {

                throw new IllegalStateException(
                        "Track " + track.trackId()
                                + " does not contain enough "
                                + "dry SAR acquisitions."
                );
            }
        }
    }
}
