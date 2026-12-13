package InSAR4SMCore.InSAR4SMExecution.Processing;

import InSAR4SMCore.InSAR4SMExecution.Acquisition.*;
import InSAR4SMCore.InSAR4SMExecution.Acquisition.DryAcquisitionSearchService.*;
import InSAR4SMCore.InSAR4SMExecution.Acquisition.DatasetInventoryService.*;
import InSAR4SMCore.InSAR4SMExecution.Authentication.*;
import InSAR4SMCore.InSAR4SMExecution.Communication.*;
import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMPythonEventParser.PythonEvent;
import InSAR4SMCore.InSAR4SMExecution.Configuration.InSAR4SMExecutionConfiguration.SatelliteMission;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMAOIExecution.Stage;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMExecutionService.*;
import InSAR4SMCore.InSAR4SMExecution.Processing.InSAR4SMProcessingResult.*;
import InSAR4SMCore.InSAR4SMExecution.Results.InSAR4SMResultService;

import com.fasterxml.jackson.databind.JsonNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.*;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;

/** Coordinates the scientific operations. Python remains responsible for
 * scientific validation, provider retry logic and dry-acquisition selection. */
@Service
public class InSAR4SMScientificPipeline implements ScientificPipeline {
    private static final Logger LOGGER = LoggerFactory.getLogger(InSAR4SMScientificPipeline.class);
    // Do not filter tracks by the user-selected minimum number of dry observations.
    private static final int MINIMUM_TOTAL_ACQUISITIONS = 1;
    private final InSAR4SMContainerService containers;
    private final InSAR4SMContainerConfiguration configuration;
    private final InSAR4SMAuthenticationService authentication;
    private final DEMExecutionService dem;
    private final ERA5ExecutionService era5;
    private final SARExecutionService sar;
    private final DryAcquisitionSearchService drySearch;
    private final DatasetInventoryService inventory;
    private final InSAR4SMProcessingService processing;
    private final InSAR4SMResultService results;
    private final InSAR4SMPythonEventParser events;
    private final int initialDays;
    private final int extensionDays;
    private final int marginMeters;
    private final LocalDate sentinelFloor;
    private final LocalDate nisarFloor;
    private final ConcurrentMap<UUID, ActiveRun> active = new ConcurrentHashMap<>();

    private static final class ActiveRun {
        volatile boolean cancelled;
        volatile String containerExecutionId;
        volatile PipelineOutcome blockedOutcome;
    }

    public InSAR4SMScientificPipeline(
            InSAR4SMContainerService containers,
            InSAR4SMContainerConfiguration configuration,
            InSAR4SMAuthenticationService authentication,
            DEMExecutionService dem, ERA5ExecutionService era5,
            SARExecutionService sar, DryAcquisitionSearchService drySearch,
            DatasetInventoryService inventory,
            InSAR4SMProcessingService processing, InSAR4SMResultService results,
            InSAR4SMPythonEventParser events,
            @Value("${insar4sm.execution.initial-search-days:90}") int initialDays,
            @Value("${insar4sm.execution.historical-extension-days:90}") int extensionDays,
            @Value("${insar4sm.execution.sar-margin-meters:125}") int marginMeters,
            @Value("${insar4sm.execution.sentinel1-history-floor:2014-01-01}") String sentinelFloor,
            @Value("${insar4sm.execution.nisar-history-floor:2025-01-01}") String nisarFloor) {
        this.containers = containers;
        this.configuration = configuration;
        this.authentication = authentication;
        this.dem = dem;
        this.era5 = era5;
        this.sar = sar;
        this.drySearch = drySearch;
        this.inventory = inventory;
        this.processing = processing;
        this.results = results;
        this.events = events;
        this.initialDays = initialDays;
        this.extensionDays = extensionDays;
        this.marginMeters = marginMeters;
        this.sentinelFloor = LocalDate.parse(sentinelFloor);
        this.nisarFloor = LocalDate.parse(nisarFloor);
        if (initialDays <= 0 || extensionDays <= 0 || marginMeters < 125) {
            throw new IllegalArgumentException("Invalid scientific search configuration.");
        }
    }

    @Override public boolean isReady() {
        // Infrastructure availability is checked independently by ExecutionService.
        // This is not a claim that the current image has passed a scientific test.
        return "/data".equals(configuration.getContainerDataDirectory())
                && "insar4sm.java_service_integration".equals(configuration.getPythonModule());
    }

    @Override public boolean canResumeInterrupted(UUID jobId) {
        // Never resume after a management restart until orphan containers and
        // any already-committed results have been reconciled.
        return false;
    }

    @Override public void cancel(UUID jobId) {
        ActiveRun run = active.get(jobId);
        if (run != null) run.cancelled = true;
    }

    @Override public PipelineOutcome execute(PipelineContext context) throws Exception {
        Objects.requireNonNull(context);
        ActiveRun run = new ActiveRun();
        if (active.putIfAbsent(context.jobId(), run) != null) {
            throw new IllegalStateException("Scientific pipeline already active for this job.");
        }
        // A cancellation can arrive before Docker registers the execution ID.
        // Poll while cancellation is pending to cover that registration race.
        ScheduledExecutorService cancellation = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "insar4sm-container-cancellation");
            thread.setDaemon(true);
            return thread;
        });
        cancellation.scheduleWithFixedDelay(() -> {
            try {
                String id = run.containerExecutionId;
                if (run.cancelled && id != null) containers.cancelExecution(id);
            } catch (RuntimeException ignored) {
                LOGGER.warn("Container cancellation check failed for job {}.", context.jobId());
            }
        }, 0, 250, TimeUnit.MILLISECONDS);
        try {
            return executeInternal(context, run);
        } catch (CancellationException ex) {
            return PipelineOutcome.CANCELLED;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return PipelineOutcome.CANCELLED;
        } catch (PipelineBlocked ex) {
            return ex.outcome;
        } catch (Exception ex) {
            if (isCancelled(context, run)) return PipelineOutcome.CANCELLED;
            LOGGER.warn("Scientific pipeline failed for AOI {}: {}", context.aoiCode(), ex.getClass().getSimpleName());
            return PipelineOutcome.FAILED;
        } finally {
            String id = run.containerExecutionId;
            if (id != null && containers.isExecutionActive(id)) containers.cancelExecution(id);
            cancellation.shutdownNow();
            active.remove(context.jobId(), run);
        }
    }

    private PipelineOutcome executeInternal(PipelineContext c, ActiveRun run) throws Exception {
        checkCancelled(c, run);
        SatelliteMission mission = c.configuration().getSatelliteMission();
        int minimum = c.configuration().getMinimumDryAcquisitions();
        String sensor = sar.resolvePythonSensor(mission);
        String aoi = c.aoiCode();
        LocalDate target = c.targetDate();
        LocalDate floor = mission == SatelliteMission.SENTINEL_1 ? sentinelFloor : nisarFloor;
        if (target.isBefore(floor)) return PipelineOutcome.INSUFFICIENT_DATA;
        Instant end = target.atTime(23, 59, 59).toInstant(ZoneOffset.UTC);
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        final Instant searchEnd = end.isAfter(now) ? now : end;
        LocalDate initial = target.minusDays(initialDays - 1L);
        if (initial.isBefore(floor)) initial = floor;
        String soilDirectory = configuration.getSoilGridsDirectory() + "/" + aoi;
        String sandFile = soilDirectory + "/sand.tif";
        String clayFile = soilDirectory + "/clay.tif";
        String executionId = UUID.randomUUID().toString();
        report(c, run, Stage.AUTHENTICATION);
        authenticate(c, run, sensor);
        report(c, run, Stage.DEM);
        InSAR4SMContainerResult demResult = invoke(c, run, newId(), id ->
                dem.execute(id, aoi, c.imageId(), progress(c, "dem")));
        requireSuccess(c, run, demResult, "dem", null);
        // DEM and ERA5 are validated/reused by their Python acquisition wrappers.
        registerIfDescribed(c, demResult, "dem", DatasetType.DEM, null, null, null);

        DryAcquisitionSearchResult search = drySearch.execute(
                executionId, aoi, mission, target, minimum, initial, floor, extensionDays,
                (id, code, selectedMission, window, required, cancelled) -> {
                    try {
                        checkCancelled(c, run);
                        Instant start = window.startDate().atStartOfDay().toInstant(ZoneOffset.UTC);
                        if (!start.isBefore(searchEnd)) return new SearchAssessment(List.of(), false);
                        report(c, run, Stage.SAR);
                        InSAR4SMContainerResult sarResult = invoke(c, run, newId(), operationId ->
                                sar.execute(operationId, code, selectedMission, start, searchEnd,
                                        marginMeters, MINIMUM_TOTAL_ACQUISITIONS, c.imageId(),
                                        c.authenticationSessionId(), progress(c, "sar")));
                        if (sarResult.isNoData()) return new SearchAssessment(List.of(), false);
                        requireSuccess(c, run, sarResult, "sar", "NASA");
                        JsonNode sarPayload = completed(sarResult, "sar");
                        JsonNode stacks = sarPayload.path("stacks");
                        if (!stacks.isArray() || stacks.isEmpty()
                                || sarPayload.path("stack_count").asInt(-1) != stacks.size()) {
                            throw new IOException("Missing validated SAR stack descriptors.");
                        }

                        report(c, run, Stage.ERA5);
                        InSAR4SMContainerResult eraResult = invoke(c, run, newId(), operationId ->
                                era5.execute(operationId, code, start, searchEnd, c.imageId(),
                                        c.authenticationSessionId(), progress(c, "era5")));
                        requireSuccess(c, run, eraResult, "era5", "COPERNICUS");
                        JsonNode eraPayload = completed(eraResult, "era5");
                        InputDescriptor meteo = descriptor(eraPayload, "era5/" + code + "/");
                        registerIfDescribed(c, eraResult, "era5", DatasetType.ERA5_LAND,
                                null, null, null);
                        List<TrackInput> trackInputs = new ArrayList<>();
                        DatasetType type = selectedMission == SatelliteMission.SENTINEL_1
                                ? DatasetType.SENTINEL_1 : DatasetType.NISAR;
                        for (JsonNode stack : stacks) {
                            checkCancelled(c, run);
                            String track = text(stack, "trackId");
                            InputDescriptor input = descriptor(stack, "sar/" + code + "/" + sensor + "/");
                            // Register only when the Python event supplies actual geographic coverage.
                            registerArtifact(c, stack, type, track, sar.resolvePolarization(selectedMission),
                                    optionalText(stack, "productVersion"));
                            trackInputs.add(new TrackInput(track, input, meteo));
                        }
                        report(c, run, Stage.DRY_ACQUISITIONS);
                        return invoke(c, run, id, operationId -> drySearch.evaluatePreparedTracks(
                                operationId, code, selectedMission, window, required, sandFile, clayFile,
                                trackInputs, c.imageId(), () -> isCancelled(c, run), progress(c, "dry-acquisitions")));
                    } catch (PipelineBlocked blocked) {
                        // DryAcquisitionSearchService converts evaluator exceptions into search status.
                        // Preserve the provider-specific reason for the job lifecycle.
                        run.blockedOutcome = blocked.outcome;
                        throw blocked;
                    }
                }, () -> isCancelled(c, run), attempt -> {});

        if (run.blockedOutcome != null) return run.blockedOutcome;
        if (search.isCancelled() || isCancelled(c, run)) return PipelineOutcome.CANCELLED;
        if (search.isInsufficientData()) return PipelineOutcome.INSUFFICIENT_DATA;
        if (!search.isSuccessful()) return PipelineOutcome.FAILED;
        report(c, run, Stage.PROCESSING);
        // The dry-search execution ID is also the processing manifest identity.
        var processed = invoke(c, run, executionId, id -> processing.executeWithManifest(
                id, search, c.imageId(), progress(c, "process")));
        requireSuccess(c, run, processed.containerResult(), "process", null);
        report(c, run, Stage.VALIDATION);
        InSAR4SMProcessingResult validated = toProcessingResult(c, processed);
        report(c, run, Stage.RESULTS);
        // COMPLETED is returned only after the results database transaction succeeds.
        var persisted = results.persist(c, validated);
        if (persisted.isEmpty()) throw new IOException("No results persisted.");
        return PipelineOutcome.COMPLETED;
    }

    private void authenticate(PipelineContext c, ActiveRun run, String sensor) throws Exception {
        UUID session = c.authenticationSessionId();
        if (!authentication.hasCredentials(session)) throw new PipelineBlocked(PipelineOutcome.CREDENTIALS_REQUIRED);
        authentication.startAuthentication(session);
        InSAR4SMCredentials credentials = authentication.getCredentials(session);
        try {
            var result = invoke(c, run, newId(), id -> containers.executeAuthenticated(
                    id, List.of("authenticate", "--sensor", sensor), c.imageId(),
                    progress(c, "authenticate"), credentials.getNasaUsername(),
                    credentials.getNasaPassword(), credentials.getCopernicusApiToken()));
            requireSuccess(c, run, result, "authenticate", null);
            JsonNode payload = completed(result, "authenticate");
            boolean nasa = payload.path("nasaAuthenticated").asBoolean(false);
            boolean cds = payload.path("copernicusAuthenticated").asBoolean(false);
            boolean asf = !"S1".equals(sensor) || payload.path("asfAuthenticated").asBoolean(false);
            if (nasa && asf) authentication.markNasaAuthenticated(session);
            else authentication.markNasaAuthenticationFailed(session);
            if (cds) authentication.markCopernicusAuthenticated(session);
            else authentication.markCopernicusAuthenticationFailed(session);
            if (!nasa || !cds || !asf) throw new PipelineBlocked(PipelineOutcome.FAILED);
        } finally { credentials.clear(); }
    }

    private void requireSuccess(PipelineContext c, ActiveRun run, InSAR4SMContainerResult result,
                                String stage, String defaultProvider) throws PipelineBlocked {
        if (isCancelled(c, run) || result.isCancelled()) throw new PipelineBlocked(PipelineOutcome.CANCELLED);
        if (result.isSuccessful()) return;
        if (result.isCredentialsRequired() || result.isAuthenticationFailed()) {
            String provider = events.findTerminalEvent(result.getStandardOutput(), stage)
                    .map(PythonEvent::provider).orElse(defaultProvider);
            boolean nasa = provider == null || "NASA".equalsIgnoreCase(provider) || "ASF".equalsIgnoreCase(provider);
            boolean cds = provider == null || "COPERNICUS".equalsIgnoreCase(provider) || "CDS".equalsIgnoreCase(provider);
            if (!nasa && !cds) { nasa = true; cds = true; }
            UUID session = c.authenticationSessionId();
            if (authentication.sessionExists(session)) {
                if (result.isCredentialsRequired()) {
                    if (nasa) authentication.markNasaCredentialsRequired(session);
                    if (cds) authentication.markCopernicusCredentialsRequired(session);
                } else {
                    if (nasa) authentication.markNasaAuthenticationFailed(session);
                    if (cds) authentication.markCopernicusAuthenticationFailed(session);
                }
            }
            throw new PipelineBlocked(result.isCredentialsRequired()
                    ? PipelineOutcome.CREDENTIALS_REQUIRED : PipelineOutcome.FAILED);
        }
        throw new PipelineBlocked(PipelineOutcome.FAILED);
    }

    private Consumer<String> progress(PipelineContext c, String stage) {
        return line -> events.parse(line).filter(event -> event.matchesStage(stage))
                .filter(event -> event.aoiCode() == null || c.aoiCode().equals(event.aoiCode()))
                .ifPresent(event -> c.progressReporter().accept(event.toProgressUpdate()));
    }

    private JsonNode completed(InSAR4SMContainerResult result, String stage) throws IOException {
        return events.findCompletedEvent(result.getStandardOutput(), stage)
                .orElseThrow(() -> new IOException("Missing completed Python event: " + stage)).payload();
    }

    private InputDescriptor descriptor(JsonNode node, String expectedPrefix) throws IOException {
        String path = text(node, "path");
        String relative = text(node, "relativePath");
        if (!relative.startsWith(expectedPrefix) || !path.equals("/data/" + relative)) {
            throw new IOException("Acquisition path mismatch.");
        }
        // The inventory path resolver checks shared-volume containment.
        inventory.resolveDatasetPath(relative);
        return new InputDescriptor(path, text(node, "sha256"), positiveLong(node, "sizeBytes"));
    }

    private void registerIfDescribed(PipelineContext c, InSAR4SMContainerResult result,
                                     String stage, DatasetType type, String track, String polarization,
                                     String version) throws IOException {
        registerArtifact(c, completed(result, stage), type, track, polarization, version);
    }

    private void registerArtifact(PipelineContext c, JsonNode node, DatasetType type,
                                  String track, String polarization, String version) throws IOException {
        GeographicCoverage coverage = geographicCoverage(node);
        if (coverage == null || !node.path("relativePath").isTextual()
                || !node.path("sha256").isTextual() || !node.path("validatedAt").isTextual()) {
            LOGGER.debug("No explicit geographic inventory descriptor for {} / {}.", c.aoiCode(), type);
            return;
        }
        boolean sarType = type == DatasetType.SENTINEL_1 || type == DatasetType.NISAR;
        // Do not manufacture a provider product version. Image identity is used
        // as a separate compatibility key, not as the provider version.
        if (sarType && (version == null || version.isBlank())) return;
        Instant first = null, last = null;
        if (type == DatasetType.ERA5_LAND) {
            first = optionalInstant(node, "validatedCoverageStart");
            last = optionalInstant(node, "validatedCoverageEnd");
        } else if (sarType) {
            first = optionalInstant(node, "firstAcquisition");
            last = optionalInstant(node, "lastAcquisition");
        }
        if ((type == DatasetType.ERA5_LAND || sarType) && (first == null || last == null)) return;
        String source = optionalText(node, "source");
        if (source == null) return;
        String compatibility = type.name() + ":" + c.imageId() + ":" + c.aoiCode()
                + ":" + Objects.toString(track, "") + ":" + Objects.toString(polarization, "")
                + ":" + Objects.toString(version, "");
        DatasetRecord record = inventory.registerArtifact(type, source, compatibility, c.aoiCode(),
                track, polarization, version, coverage, first, last, null,
                Instant.parse(text(node, "validatedAt")), text(node, "relativePath"),
                positiveLong(node, "sizeBytes"), text(node, "sha256"));
        if (node.path("reused").asBoolean(false)) inventory.recordReuse(record.id());
    }

    private static GeographicCoverage geographicCoverage(JsonNode node) {
        // Only accept explicitly identified WGS84 bounds, never projected x/y bounds.
        JsonNode bounds = node.path("boundsWgs84");
        if (bounds.isMissingNode()) bounds = node.path("geographicCoverage");
        if (bounds.isArray() && bounds.size() == 4) {
            for (JsonNode value : bounds) if (!value.isNumber()) return null;
            return new GeographicCoverage(bounds.get(0).doubleValue(), bounds.get(1).doubleValue(),
                    bounds.get(2).doubleValue(), bounds.get(3).doubleValue());
        }
        if (bounds.isObject()) {
            String[] fields = {"minLongitude", "minLatitude", "maxLongitude", "maxLatitude"};
            for (String field : fields) if (!bounds.path(field).isNumber()) return null;
            return new GeographicCoverage(bounds.path(fields[0]).doubleValue(), bounds.path(fields[1]).doubleValue(),
                    bounds.path(fields[2]).doubleValue(), bounds.path(fields[3]).doubleValue());
        }
        return null;
    }

    private InSAR4SMProcessingResult toProcessingResult(PipelineContext c,
                                                        InSAR4SMProcessingService.ProcessingRun run) throws IOException {
        JsonNode root = Objects.requireNonNull(run.resultManifest(), "Validated result manifest required.");
        List<TrackProcessingResult> tracks = new ArrayList<>();
        for (JsonNode track : array(root, "trackResults")) {
            tracks.add(new TrackProcessingResult(text(track, "trackId"),
                    ProcessingStatus.valueOf(text(track, "status")),
                    dates(track, "sarAcquisitionDates"), dates(track, "dryAcquisitionDates"),
                    dates(track, "resultAcquisitionDates"), instant(track, "startedAt"),
                    instant(track, "completedAt"), outputFiles(track, "outputFiles"),
                    optionalText(track, "errorMessage")));
        }
        return new InSAR4SMProcessingResult(text(root, "executionId"), text(root, "processingAttemptId"),
                c.aoiId(), text(root, "aoiCode"), SatelliteMission.valueOf(text(root, "satelliteMission")),
                LocalDate.parse(text(root, "targetDate")), LocalDate.parse(text(root, "historicalStartDate")),
                LocalDate.parse(text(root, "historicalEndDate")), c.configuration().getMinimumDryAcquisitions(),
                ProcessingStatus.valueOf(text(root, "status")), run.containerResult().getImageReference(),
                text(root, "imageId"), text(root, "algorithmVersion"), run.resultManifestRelativePath(),
                instant(root, "requestedAt"), instant(root, "startedAt"), instant(root, "completedAt"),
                instant(root, "validatedAt"), tracks, outputFiles(root, "additionalOutputFiles"),
                run.containerResult(), optionalText(root, "errorMessage"));
    }

    private static List<OutputFile> outputFiles(JsonNode parent, String field) throws IOException {
        List<OutputFile> files = new ArrayList<>();
        for (JsonNode node : array(parent, field)) {
            if (!node.path("validated").isBoolean() || !node.path("validated").booleanValue()) {
                throw new IOException("Unvalidated output file.");
            }
            files.add(new OutputFile(OutputType.valueOf(text(node, "outputType")),
                    OutputFormat.valueOf(text(node, "outputFormat")), text(node, "relativePath"),
                    optionalText(node, "trackId"), optionalInstant(node, "acquisitionDate"),
                    instant(node, "generatedAt"), instant(node, "validatedAt"), positiveLong(node, "sizeBytes"),
                    text(node, "checksum"), optionalText(node, "coordinateReferenceSystem"),
                    optionalText(node, "measurementUnit"), true));
        }
        return files;
    }

    private static List<Instant> dates(JsonNode parent, String field) throws IOException {
        List<Instant> dates = new ArrayList<>();
        for (JsonNode value : array(parent, field)) {
            if (!value.isTextual()) throw new IOException("Invalid acquisition timestamp.");
            dates.add(Instant.parse(value.textValue()));
        }
        return dates;
    }

    private static JsonNode array(JsonNode parent, String field) throws IOException {
        JsonNode value = parent.path(field);
        if (!value.isArray()) throw new IOException("Missing array: " + field);
        return value;
    }
    private static String text(JsonNode parent, String field) throws IOException {
        String value = optionalText(parent, field);
        if (value == null || value.isBlank()) throw new IOException("Missing field: " + field);
        return value;
    }
    private static String optionalText(JsonNode parent, String field) {
        JsonNode value = parent.path(field);
        return value.isTextual() ? value.textValue() : null;
    }
    private static Instant instant(JsonNode parent, String field) throws IOException {
        return Instant.parse(text(parent, field));
    }
    private static Instant optionalInstant(JsonNode parent, String field) {
        String value = optionalText(parent, field);
        return value == null ? null : Instant.parse(value);
    }
    private static long positiveLong(JsonNode parent, String field) throws IOException {
        JsonNode value = parent.path(field);
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() <= 0)
            throw new IOException("Invalid positive integer: " + field);
        return value.longValue();
    }
    private static String newId() { return UUID.randomUUID().toString(); }
    private boolean isCancelled(PipelineContext c, ActiveRun run) {
        return run.cancelled || c.cancellationRequested().getAsBoolean() || Thread.currentThread().isInterrupted();
    }
    private void checkCancelled(PipelineContext c, ActiveRun run) {
        if (isCancelled(c, run)) throw new CancellationException("Scientific execution cancelled.");
    }
    private void report(PipelineContext c, ActiveRun run, Stage stage) {
        checkCancelled(c, run);
        c.reporter().report(stage);
    }
    @FunctionalInterface private interface Operation<T> { T execute(String executionId) throws Exception; }
    private <T> T invoke(PipelineContext c, ActiveRun run, String id, Operation<T> operation) throws Exception {
        checkCancelled(c, run);
        run.containerExecutionId = id;
        try {
            checkCancelled(c, run);
            return operation.execute(id);
        } finally {
            if (containers.isExecutionActive(id)) containers.cancelExecution(id);
            run.containerExecutionId = null;
        }
    }
    private static final class PipelineBlocked extends Exception {
        private final PipelineOutcome outcome;
        PipelineBlocked(PipelineOutcome outcome) { super(outcome.name()); this.outcome = outcome; }
    }
}
