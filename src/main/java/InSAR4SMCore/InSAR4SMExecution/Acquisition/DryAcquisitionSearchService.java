package InSAR4SMCore.InSAR4SMExecution.Acquisition;

import InSAR4SMCore.InSAR4SMExecution.Configuration
        .InSAR4SMExecutionConfiguration;
import InSAR4SMCore.InSAR4SMExecution.Configuration
        .InSAR4SMExecutionConfiguration.SatelliteMission;

import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMContainerConfiguration;
import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMContainerService;
import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMContainerResult;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import java.nio.file.Files;
import java.nio.file.Path;
import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

@Service
public class DryAcquisitionSearchService {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(
                    DryAcquisitionSearchService.class
            );

    private static final int MAX_HISTORY_DAYS = 360;

    private final InSAR4SMContainerService containerService;
    private final InSAR4SMContainerConfiguration configuration;
    private final ObjectMapper objectMapper;
    private final Path sharedDataDirectory;

    public DryAcquisitionSearchService(
            InSAR4SMContainerService containerService,
            InSAR4SMContainerConfiguration configuration,
            ObjectMapper objectMapper,
            @Value("${insar4sm.execution.management-data-directory:data}")
            String sharedDataDirectory) {
        this.containerService = containerService;
        this.configuration = configuration;
        this.objectMapper = objectMapper;
        this.sharedDataDirectory = Path.of(sharedDataDirectory)
                .toAbsolutePath().normalize();
    }

    public record InputDescriptor(String path, String sha256, long sizeBytes) {
        public InputDescriptor {
            if (path == null || !path.startsWith("/data/")
                    || java.util.Arrays.asList(path.split("/")).contains("..")
                    || path.contains("\\")
                    || sha256 == null || !sha256.matches("[a-fA-F0-9]{64}")
                    || sizeBytes <= 0) {
                throw new IllegalArgumentException("Invalid input descriptor.");
            }
        }
    }

    public record TrackInput(String trackId, InputDescriptor stackFile,
                             InputDescriptor meteoFile) {
        public TrackInput {
            if (trackId == null || trackId.isBlank()) {
                throw new IllegalArgumentException("Track ID is required.");
            }
            Objects.requireNonNull(stackFile);
            Objects.requireNonNull(meteoFile);
        }
    }

    public enum SearchStatus {
        COMPLETED,
        INSUFFICIENT_DATA,
        CANCELLED,
        FAILED
    }

    public record SearchWindow(
            LocalDate startDate,
            LocalDate endDate) {

        public SearchWindow {

            Objects.requireNonNull(startDate);
            Objects.requireNonNull(endDate);

            if (startDate.isAfter(endDate)) {

                throw new IllegalArgumentException(
                        "Search start date cannot be after end date."
                );
            }
        }
    }

    public record TrackAssessment(
            String trackId,
            List<Instant> sarAcquisitionDates,
            List<Instant> dryAcquisitionDates,
            InputDescriptor stackFile,
            InputDescriptor meteoFile) {

        public TrackAssessment(String trackId, List<Instant> sarAcquisitionDates,
                               List<Instant> dryAcquisitionDates) {
            this(trackId, sarAcquisitionDates, dryAcquisitionDates, null, null);
        }

        public TrackAssessment {

            if (trackId == null || trackId.isBlank()) {

                throw new IllegalArgumentException(
                        "Track ID is required."
                );
            }

            sarAcquisitionDates =
                    normalizeDates(sarAcquisitionDates);

            dryAcquisitionDates =
                    normalizeDates(dryAcquisitionDates);

            if (!new HashSet<>(sarAcquisitionDates)
                    .containsAll(dryAcquisitionDates)) {

                throw new IllegalArgumentException(
                        "Dry acquisitions must correspond "
                                + "to actual SAR acquisitions."
                );
            }
        }

        public int getTotalAcquisitionCount() {

            return sarAcquisitionDates.size();
        }

        public int getDryAcquisitionCount() {

            return dryAcquisitionDates.size();
        }

        public boolean meetsMinimum(int minimum) {

            return getDryAcquisitionCount() >= minimum;
        }
    }

    public record SearchAssessment(
            List<TrackAssessment> tracks,
            boolean historicalAvailabilityExhausted) {

        public SearchAssessment {

            tracks = List.copyOf(
                    Objects.requireNonNull(tracks)
            );

            Set<String> trackIds = new HashSet<>();

            for (TrackAssessment track : tracks) {

                if (!trackIds.add(track.trackId())) {

                    throw new IllegalArgumentException(
                            "Duplicate SAR track assessment."
                    );
                }
            }
        }
    }

    public record SearchAttempt(
            int attemptNumber,
            SearchWindow searchWindow,
            Instant startedAt,
            Instant completedAt,
            List<TrackAssessment> tracks,
            boolean historicalAvailabilityExhausted) {

        public SearchAttempt {

            tracks = List.copyOf(tracks);
        }

        public long getDurationMs() {

            return Duration.between(
                    startedAt,
                    completedAt
            ).toMillis();
        }
    }

    public record DryAcquisitionSearchResult(
            String executionId,
            String aoiCode,
            SatelliteMission satelliteMission,
            LocalDate targetDate,
            int minimumDryAcquisitions,
            SearchStatus status,
            SearchWindow finalSearchWindow,
            Instant startedAt,
            Instant completedAt,
            List<SearchAttempt> attempts,
            List<TrackAssessment> tracks,
            String errorMessage) {

        public DryAcquisitionSearchResult {

            attempts = List.copyOf(attempts);

            tracks = List.copyOf(tracks);
        }

        public boolean isSuccessful() {

            return status == SearchStatus.COMPLETED;
        }

        public boolean isInsufficientData() {

            return status == SearchStatus.INSUFFICIENT_DATA;
        }

        public boolean isCancelled() {

            return status == SearchStatus.CANCELLED;
        }

        public boolean isFailed() {

            return status == SearchStatus.FAILED;
        }

        public int getAttemptCount() {

            return attempts.size();
        }

        public int getExtensionCount() {

            return Math.max(
                    0,
                    attempts.size() - 1
            );
        }

        public long getDurationMs() {

            return Duration.between(
                    startedAt,
                    completedAt
            ).toMillis();
        }

        public List<TrackAssessment> getEligibleTracks() {

            return tracks.stream()
                    .filter(track ->
                            track.meetsMinimum(
                                    minimumDryAcquisitions
                            )
                    )
                    .toList();
        }

        public java.util.Optional<TrackAssessment> selectEligibleTrack(String trackId) {
            Objects.requireNonNull(trackId, "Track ID is required.");
            return getEligibleTracks().stream()
                    .filter(track -> track.trackId().equals(trackId))
                    .findFirst();
        }

        public List<TrackAssessment> getInsufficientTracks() {

            return tracks.stream()
                    .filter(track ->
                            !track.meetsMinimum(
                                    minimumDryAcquisitions
                            )
                    )
                    .toList();
        }
    }

    @FunctionalInterface
    public interface DryAcquisitionEvaluator {

        SearchAssessment evaluate(
                String executionId,
                String aoiCode,
                SatelliteMission satelliteMission,
                SearchWindow searchWindow,
                int minimumDryAcquisitions,
                BooleanSupplier cancellationRequested
        ) throws Exception;
    }

    public DryAcquisitionSearchResult execute(
            String executionId,
            String aoiCode,
            SatelliteMission satelliteMission,
            LocalDate targetDate,
            int minimumDryAcquisitions,
            LocalDate initialStartDate,
            LocalDate earliestAvailableDate,
            int extensionDays,
            DryAcquisitionEvaluator evaluator,
            BooleanSupplier cancellationRequested,
            Consumer<SearchAttempt> progressConsumer) {

        validateInputs(
                executionId,
                aoiCode,
                satelliteMission,
                targetDate,
                minimumDryAcquisitions,
                initialStartDate,
                earliestAvailableDate,
                extensionDays
        );

        Objects.requireNonNull(
                evaluator,
                "Dry acquisition evaluator is required."
        );

        Objects.requireNonNull(
                cancellationRequested,
                "Cancellation supplier is required."
        );

        Objects.requireNonNull(
                progressConsumer,
                "Progress consumer is required."
        );

        Instant startedAt = Instant.now();

        List<SearchAttempt> attempts =
                new ArrayList<>();

        List<TrackAssessment> latestTracks =
                List.of();

        LocalDate historyFloor = targetDate.minusDays(MAX_HISTORY_DAYS);
        if (earliestAvailableDate.isAfter(historyFloor)) {
            historyFloor = earliestAvailableDate;
        }
        LocalDate currentStartDate = initialStartDate;
        if (currentStartDate.isBefore(historyFloor)) {
            currentStartDate = historyFloor;
        }

        SearchWindow currentWindow =
                new SearchWindow(
                        currentStartDate,
                        targetDate
                );

        SearchStatus status = SearchStatus.FAILED;

        String errorMessage = null;

        int attemptNumber = 0;

        try {

            while (true) {

                if (cancellationRequested.getAsBoolean()
                        || Thread.currentThread().isInterrupted()) {

                    status = SearchStatus.CANCELLED;

                    errorMessage =
                            "Dry acquisition search cancelled.";

                    break;
                }

                attemptNumber++;

                Instant attemptStartedAt =
                        Instant.now();

                LOGGER.info(
                        "Dry acquisition search attempt {} "
                                + "for AOI {} using {}. "
                                + "Period: {} to {}. "
                                + "Minimum dry acquisitions: {}. "
                                + "Started at: {}",
                        attemptNumber,
                        aoiCode,
                        satelliteMission,
                        currentWindow.startDate(),
                        currentWindow.endDate(),
                        minimumDryAcquisitions,
                        attemptStartedAt
                );

                SearchAssessment assessment =
                        evaluator.evaluate(
                                executionId,
                                aoiCode,
                                satelliteMission,
                                currentWindow,
                                minimumDryAcquisitions,
                                cancellationRequested
                        );

                if (cancellationRequested.getAsBoolean()
                        || Thread.currentThread().isInterrupted()) {

                    status = SearchStatus.CANCELLED;

                    errorMessage =
                            "Dry acquisition search cancelled.";

                    break;
                }

                Objects.requireNonNull(
                        assessment,
                        "Python search assessment is required."
                );

                List<TrackAssessment> currentTracks = assessment.tracks();

                validateTrackDates(
                        currentTracks,
                        currentWindow
                );

                // Coverage is measured over the common valid footprint of all
                // acquisitions in the current window. An expanded window can
                // make a previously seen track ineligible. Keep its old attempt
                // in history, but never use stale descriptors for processing.
                logTracksNoLongerEligible(aoiCode, latestTracks, currentTracks);
                latestTracks = currentTracks;

                Instant attemptCompletedAt =
                        Instant.now();

                SearchAttempt attempt =
                        new SearchAttempt(
                                attemptNumber,
                                currentWindow,
                                attemptStartedAt,
                                attemptCompletedAt,
                                latestTracks,
                                assessment
                                        .historicalAvailabilityExhausted()
                        );

                attempts.add(attempt);

                publishProgress(
                        progressConsumer,
                        attempt
                );

                if (hasEnoughDryAcquisitions(
                        latestTracks,
                        minimumDryAcquisitions)) {

                    status = SearchStatus.COMPLETED;

                    LOGGER.info(
                            "Required dry acquisitions found "
                                    + "for AOI {} using {} "
                                    + "after {} attempts at {}.",
                            aoiCode,
                            satelliteMission,
                            attemptNumber,
                            attemptCompletedAt
                    );

                    break;
                }

                if (assessment
                        .historicalAvailabilityExhausted()

                        || !currentWindow.startDate()
                        .isAfter(historyFloor)) {

                    status =
                            SearchStatus.INSUFFICIENT_DATA;

                    errorMessage =
                            "Insufficient dry SAR acquisitions "
                                    + "within available historical data (maximum 360 days).";

                    break;
                }

                long remainingDays = java.time.temporal.ChronoUnit.DAYS.between(
                        historyFloor, currentWindow.startDate());
                LocalDate nextStartDate = currentWindow.startDate()
                        .minusDays(Math.min((long) extensionDays, remainingDays));

                LOGGER.info(
                        "Extending historical search for AOI {} "
                                + "using {}. "
                                + "Previous start: {}. "
                                + "New start: {}. "
                                + "Target date: {}. "
                                + "Extended at: {}.",
                        aoiCode,
                        satelliteMission,
                        currentWindow.startDate(),
                        nextStartDate,
                        targetDate,
                        Instant.now()
                );

                currentWindow =
                        new SearchWindow(
                                nextStartDate,
                                targetDate
                        );
            }

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            status = SearchStatus.CANCELLED;

            errorMessage =
                    "Dry acquisition search interrupted.";

        } catch (Exception exception) {

            status = cancellationRequested.getAsBoolean()
                    ? SearchStatus.CANCELLED : SearchStatus.FAILED;

            errorMessage =
                    "Dry acquisition search failed: "
                            + exception.getClass()
                            .getSimpleName();

            LOGGER.warn(
                    "Dry acquisition search failed "
                            + "for AOI {} using {} at {}: {}",
                    aoiCode,
                    satelliteMission,
                    Instant.now(),
                    exception.getClass().getSimpleName()
            );
        }

        Instant completedAt = Instant.now();

        return new DryAcquisitionSearchResult(
                executionId,
                aoiCode,
                satelliteMission,
                targetDate,
                minimumDryAcquisitions,
                status,
                currentWindow,
                startedAt,
                completedAt,
                attempts,
                latestTracks,
                errorMessage
        );
    }

    public SearchAssessment evaluatePreparedTracks(
            String executionId, String aoiCode, SatelliteMission mission,
            SearchWindow window, int minimumDryAcquisitions,
            String sandFile, String clayFile, List<TrackInput> tracks,
            String pinnedImageId, BooleanSupplier cancellationRequested,
            Consumer<String> logConsumer) throws IOException, InterruptedException {

        return evaluatePreparedTracks(executionId, aoiCode, mission, window,
                minimumDryAcquisitions, sandFile, clayFile, tracks, null,
                pinnedImageId, cancellationRequested, logConsumer);
    }

    public SearchAssessment evaluatePreparedTracks(
            String executionId, String aoiCode, SatelliteMission mission,
            SearchWindow window, int minimumDryAcquisitions,
            String sandFile, String clayFile, List<TrackInput> tracks,
            UUID batchId, String pinnedImageId, BooleanSupplier cancellationRequested,
            Consumer<String> logConsumer) throws IOException, InterruptedException {

        validateMinimumDryAcquisitions(minimumDryAcquisitions);
        if (executionId == null || !executionId.matches("[a-zA-Z0-9][a-zA-Z0-9_-]{0,100}")
                || aoiCode == null || !aoiCode.matches("AOI-\\d+-\\d+")) {
            throw new IllegalArgumentException("Invalid execution or AOI ID.");
        }
        if (mission != SatelliteMission.NISAR) {
            throw new IllegalArgumentException("Only NISAR is supported.");
        }
        Objects.requireNonNull(window);
        Objects.requireNonNull(logConsumer);
        Objects.requireNonNull(cancellationRequested);
        tracks = List.copyOf(tracks);
        checkCancellation(cancellationRequested);
        String sensor = configuration.getSupportedSensor();
        String relativeDirectory = (batchId == null ? "executions/" + executionId
                : "executions/batches/" + batchId + "/" + executionId) + "/dry-acquisitions/"
                + aoiCode + "/" + sensor + "/" + UUID.randomUUID();
        String root = configuration.getContainerDataDirectory();
        String assessmentDirectory = root + "/" + relativeDirectory;
        Path localDirectory = sharedDataDirectory.resolve(relativeDirectory).normalize();
        Files.createDirectories(localDirectory);
        if (!localDirectory.toRealPath().startsWith(sharedDataDirectory.toRealPath())) {
            throw new IOException("Assessment directory outside shared volume.");
        }
        String sarDirectory = configuration.getSarDirectory() + "/" + aoiCode + "/" + sensor;
        String era5Directory = batchId == null
                ? configuration.getEra5Directory() + "/" + aoiCode
                : configuration.getEra5BatchesDirectory() + "/" + batchId;
        for (TrackInput track : tracks) {
            Path stack = Path.of(track.stackFile().path()).normalize();
            Path meteo = Path.of(track.meteoFile().path()).normalize();
            if (!stack.startsWith(Path.of(sarDirectory))
                    || !meteo.startsWith(Path.of(era5Directory))) {
                throw new IllegalArgumentException("Track input outside expected dataset directory.");
            }
            if (batchId != null) {
                Path relative = Path.of(sarDirectory).relativize(stack);
                if (relative.getNameCount() < 2
                        || !relative.getName(0).toString().endsWith("_batch_" + batchId)
                        || !meteo.equals(Path.of(era5Directory, "ERA5", "merged_ERA5.nc"))) {
                    throw new IllegalArgumentException("Track input outside active batch.");
                }
            }
        }
        Map<String, TrackInput> expected = new java.util.HashMap<>();
        List<Map<String, Object>> descriptors = new ArrayList<>();
        for (TrackInput track : tracks) {
            if (expected.putIfAbsent(track.trackId(), track) != null) {
                throw new IllegalArgumentException("Duplicate track input.");
            }
            descriptors.add(Map.of("trackId", track.trackId(),
                    "stackFile", track.stackFile(), "meteoFile", track.meteoFile()));
        }
        Map<String, Object> manifest = Map.ofEntries(
                Map.entry("manifestVersion", 1),
                Map.entry("executionId", executionId),
                Map.entry("aoiCode", aoiCode),
                Map.entry("sensor", sensor),
                Map.entry("minimumDryAcquisitions", minimumDryAcquisitions),
                Map.entry("aoiFile", configuration.getAoiDirectory() + "/" + aoiCode + "/aoi.geojson"),
                Map.entry("sandFile", sandFile),
                Map.entry("clayFile", clayFile),
                Map.entry("sarDirectory", sarDirectory),
                Map.entry("era5Directory", era5Directory),
                Map.entry("assessmentDirectory", assessmentDirectory),
                Map.entry("nCPUs", 1),
                Map.entry("tracks", descriptors));
        Path request = localDirectory.resolve("dry-acquisition-request.json");
        objectMapper.writeValue(request.toFile(), manifest);
        checkCancellation(cancellationRequested);
        InSAR4SMContainerResult result = containerService.execute(executionId,
                List.of("dry-acquisitions", "--manifest", assessmentDirectory + "/" + request.getFileName()),
                pinnedImageId, logConsumer);
        if (result.isCancelled()) {
            throw new InterruptedException("Dry assessment cancelled.");
        }
        checkCancellation(cancellationRequested);
        if (!result.isSuccessful()) {
            throw new IOException("Dry assessment container failed.");
        }
        Path response = localDirectory.resolve("dry-acquisition-result.json");
        if (!Files.isRegularFile(response, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Missing dry assessment result.");
        }
        JsonNode payload = objectMapper.readTree(response.toFile());
        if (payload == null || payload.path("manifestVersion").asInt(-1) != 1
                || !executionId.equals(payload.path("executionId").asText())
                || !aoiCode.equals(payload.path("aoiCode").asText())
                || !sensor.equals(payload.path("sensor").asText())
                || payload.path("minimumDryAcquisitions").asInt(-1) != minimumDryAcquisitions
                || !payload.path("tracks").isArray()) {
            throw new IOException("Dry assessment result identity mismatch.");
        }
        List<TrackAssessment> assessments = new ArrayList<>();
        for (JsonNode node : payload.path("tracks")) {
            String trackId = node.path("trackId").asText();
            TrackInput input = expected.remove(trackId);
            if (input == null || !input.stackFile().equals(objectMapper.treeToValue(node.path("stackFile"), InputDescriptor.class))
                    || !input.meteoFile().equals(objectMapper.treeToValue(node.path("meteoFile"), InputDescriptor.class))) {
                throw new IOException("Unexpected track or input descriptor.");
            }
            TrackAssessment assessment = new TrackAssessment(trackId,
                    readDates(node.path("sarAcquisitionDates")),
                    readDates(node.path("dryAcquisitionDates")), input.stackFile(), input.meteoFile());
            if (!node.path("meetsMinimum").isBoolean()
                    || node.path("meetsMinimum").asBoolean() != assessment.meetsMinimum(minimumDryAcquisitions)) {
                throw new IOException("Dry acquisition count mismatch.");
            }
            assessments.add(assessment);
        }
        if (!expected.isEmpty()) {
            throw new IOException("Missing track assessments.");
        }
        validateTrackDates(assessments, window);
        return new SearchAssessment(assessments, false);
    }

    private static List<Instant> readDates(JsonNode node) throws IOException {
        if (!node.isArray()) throw new IOException("Missing acquisition dates.");
        List<Instant> dates = new ArrayList<>();
        for (JsonNode date : node) {
            if (!date.isTextual()) throw new IOException("Invalid acquisition timestamp.");
            dates.add(Instant.parse(date.asText()));
        }
        if (new HashSet<>(dates).size() != dates.size()) {
            throw new IOException("Duplicate acquisition timestamp.");
        }
        return dates;
    }

    private static void checkCancellation(BooleanSupplier requested) throws InterruptedException {
        if (requested.getAsBoolean() || Thread.currentThread().isInterrupted()) {
            throw new InterruptedException("Dry assessment cancelled.");
        }
    }

    public boolean hasEnoughDryAcquisitions(
            List<TrackAssessment> tracks,
            int minimumDryAcquisitions) {

        validateMinimumDryAcquisitions(
                minimumDryAcquisitions
        );

        if (tracks == null || tracks.isEmpty()) {

            return false;
        }

        return tracks.stream()
                .anyMatch(track ->
                        track.meetsMinimum(
                                minimumDryAcquisitions
                        )
                );
    }

    private static List<Instant> normalizeDates(
            List<Instant> dates) {

        Objects.requireNonNull(
                dates,
                "Acquisition dates are required."
        );

        return dates.stream()
                .map(Objects::requireNonNull)
                .distinct()
                .sorted()
                .toList();
    }

    private void validateTrackDates(
            List<TrackAssessment> tracks,
            SearchWindow window) {

        for (TrackAssessment track : tracks) {

            for (Instant acquisition :
                    track.sarAcquisitionDates()) {

                LocalDate acquisitionDate =
                        acquisition.atZone(
                                java.time.ZoneOffset.UTC
                        ).toLocalDate();

                if (acquisitionDate
                        .isBefore(window.startDate())

                        || acquisitionDate
                        .isAfter(window.endDate())) {

                    throw new IllegalStateException(
                            "SAR acquisition is outside "
                                    + "the evaluated search window."
                    );
                }
            }
        }
    }

    private void logTracksNoLongerEligible(
            String aoiCode,
            List<TrackAssessment> previousTracks,
            List<TrackAssessment> currentTracks) {

        Set<String> removed = new java.util.TreeSet<>();
        for (TrackAssessment track : previousTracks) {
            removed.add(track.trackId());
        }
        for (TrackAssessment track : currentTracks) {
            removed.remove(track.trackId());
        }

        if (!removed.isEmpty()) {
            LOGGER.info(
                    "SAR tracks no longer eligible in the expanded search for AOI {}: {}. "
                            + "Continuing with current coverage-qualified tracks only.",
                    aoiCode, removed);
        }
    }

    private void publishProgress(
            Consumer<SearchAttempt> progressConsumer,
            SearchAttempt attempt) {

        try {

            progressConsumer.accept(attempt);

        } catch (RuntimeException exception) {

            LOGGER.warn(
                    "Could not publish dry acquisition "
                            + "search progress."
            );
        }
    }

    private void validateMinimumDryAcquisitions(
            int minimumDryAcquisitions) {

        if (minimumDryAcquisitions
                < InSAR4SMExecutionConfiguration.MIN_DRY_ACQUISITIONS

                || minimumDryAcquisitions
                > InSAR4SMExecutionConfiguration
                .MAX_MINIMUM_DRY_ACQUISITIONS) {

            throw new IllegalArgumentException(
                    "Minimum dry acquisitions must be between 2 and 5."
            );
        }
    }

    private void validateInputs(
            String executionId,
            String aoiCode,
            SatelliteMission satelliteMission,
            LocalDate targetDate,
            int minimumDryAcquisitions,
            LocalDate initialStartDate,
            LocalDate earliestAvailableDate,
            int extensionDays) {

        if (executionId == null
                || executionId.isBlank()) {

            throw new IllegalArgumentException(
                    "Execution ID is required."
            );
        }

        if (aoiCode == null
                || !aoiCode.matches("AOI-\\d+-\\d+")) {

            throw new IllegalArgumentException(
                    "Invalid AOI code."
            );
        }

        if (satelliteMission != SatelliteMission.NISAR) {

            throw new IllegalArgumentException(
                    "Only NISAR is supported."
            );
        }

        validateMinimumDryAcquisitions(
                minimumDryAcquisitions
        );

        if (targetDate == null
                || initialStartDate == null
                || earliestAvailableDate == null) {

            throw new IllegalArgumentException(
                    "Search dates are required."
            );
        }

        if (targetDate.isAfter(
                LocalDate.now(
                        java.time.ZoneId.of("Europe/Athens")
                ))) {

            throw new IllegalArgumentException(
                    "Target date cannot be in the future."
            );
        }

        if (initialStartDate.isAfter(targetDate)) {

            throw new IllegalArgumentException(
                    "Initial search date cannot be "
                            + "after target date."
            );
        }

        if (earliestAvailableDate.isAfter(targetDate)) {

            throw new IllegalArgumentException(
                    "Historical availability begins "
                            + "after the target date."
            );
        }

        if (extensionDays <= 0) {

            throw new IllegalArgumentException(
                    "Historical extension must be positive."
            );
        }
    }
}
