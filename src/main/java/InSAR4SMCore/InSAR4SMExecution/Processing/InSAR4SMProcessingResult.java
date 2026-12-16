package InSAR4SMCore.InSAR4SMExecution.Processing;

import InSAR4SMCore.InSAR4SMExecution.Communication
        .InSAR4SMContainerResult;
import InSAR4SMCore.InSAR4SMExecution.Configuration
        .InSAR4SMExecutionConfiguration;
import InSAR4SMCore.InSAR4SMExecution.Configuration
        .InSAR4SMExecutionConfiguration.SatelliteMission;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

public class InSAR4SMProcessingResult {

    public enum ProcessingStatus {

        COMPLETED,
        PARTIALLY_COMPLETED,
        INSUFFICIENT_DATA,
        VALIDATION_FAILED,
        FAILED,
        CANCELLED
    }

    public enum OutputType {

        SOIL_MOISTURE,
        COHERENCE,
        INCIDENCE_ANGLE,
        QUALITY_MASK,
        INSAR_OBSERVABLES,
        METADATA,
        OTHER
    }

    public enum OutputFormat {

        GEOTIFF,
        SHAPEFILE,
        GEOPACKAGE,
        GEOJSON,
        CSV,
        NETCDF,
        HDF5,
        JSON,
        OTHER
    }

    public record OutputFile(

            OutputType outputType,

            OutputFormat outputFormat,

            String relativePath,

            String trackId,

            Instant acquisitionDate,

            Instant generatedAt,

            Instant validatedAt,

            Long sizeBytes,

            String checksum,

            String coordinateReferenceSystem,

            String measurementUnit,

            boolean validated

    ) {

        public OutputFile {

            Objects.requireNonNull(outputType);

            Objects.requireNonNull(outputFormat);

            Objects.requireNonNull(generatedAt);

            if (relativePath == null
                    || relativePath.isBlank()) {

                throw new IllegalArgumentException(
                        "Output file path is required."
                );
            }

            java.nio.file.Path path =
                    java.nio.file.Path.of(relativePath);

            if (path.isAbsolute()
                    || path.normalize().startsWith("..")
                    || path.normalize().toString().isBlank()) {

                throw new IllegalArgumentException(
                        "Output file path must be relative "
                                + "to shared storage."
                );
            }

            if (sizeBytes != null && sizeBytes < 0) {

                throw new IllegalArgumentException(
                        "Output file size cannot be negative."
                );
            }

            if (validated && validatedAt == null) {

                throw new IllegalArgumentException(
                        "Validated output requires "
                                + "a validation timestamp."
                );
            }

            if (validatedAt != null
                    && validatedAt.isBefore(generatedAt)) {

                throw new IllegalArgumentException(
                        "Output validation cannot "
                                + "precede generation."
                );
            }

            if (outputType == OutputType.SOIL_MOISTURE) {

                Objects.requireNonNull(
                        acquisitionDate,
                        "Soil moisture acquisition date is required."
                );

                if (trackId == null || trackId.isBlank()) {

                    throw new IllegalArgumentException(
                            "Soil moisture track ID is required."
                    );
                }
            }
        }

        public boolean isSoilMoistureResult() {

            return outputType == OutputType.SOIL_MOISTURE;
        }
    }

    public record TrackProcessingResult(

            String trackId,

            ProcessingStatus status,

            List<Instant> sarAcquisitionDates,

            List<Instant> dryAcquisitionDates,

            List<Instant> resultAcquisitionDates,

            Instant startedAt,

            Instant completedAt,

            List<OutputFile> outputFiles,

            String errorMessage

    ) {

        public TrackProcessingResult {

            if (trackId == null || trackId.isBlank()) {

                throw new IllegalArgumentException(
                        "Track ID is required."
                );
            }

            Objects.requireNonNull(status);

            sarAcquisitionDates =
                    normalizeDates(sarAcquisitionDates);

            dryAcquisitionDates =
                    normalizeDates(dryAcquisitionDates);

            resultAcquisitionDates =
                    normalizeDates(resultAcquisitionDates);

            outputFiles = List.copyOf(
                    Objects.requireNonNull(outputFiles)
            );

            Set<Instant> acquisitionDates =
                    new HashSet<>(sarAcquisitionDates);

            if (!acquisitionDates.containsAll(
                    dryAcquisitionDates)) {

                throw new IllegalArgumentException(
                        "Dry acquisitions must correspond "
                                + "to actual SAR acquisitions."
                );
            }

            if (!acquisitionDates.containsAll(
                    resultAcquisitionDates)) {

                throw new IllegalArgumentException(
                        "Result dates must correspond "
                                + "to actual SAR acquisitions."
                );
            }

            validateChronology(
                    startedAt,
                    completedAt
            );

            for (OutputFile outputFile : outputFiles) {

                if (outputFile.trackId() != null
                        && !trackId.equals(
                        outputFile.trackId())) {

                    throw new IllegalArgumentException(
                            "Output file belongs "
                                    + "to a different track."
                    );
                }

                if (outputFile.isSoilMoistureResult()

                        && !resultAcquisitionDates.contains(
                        outputFile.acquisitionDate())) {

                    throw new IllegalArgumentException(
                            "Output acquisition date is missing "
                                    + "from track result dates."
                    );
                }
            }

            if (status == ProcessingStatus.COMPLETED
                    || status
                    == ProcessingStatus.PARTIALLY_COMPLETED) {

                Objects.requireNonNull(startedAt);

                Objects.requireNonNull(completedAt);

                if (resultAcquisitionDates.isEmpty()) {

                    throw new IllegalArgumentException(
                            "Processed track must contain "
                                    + "at least one result date."
                    );
                }

                for (Instant resultDate :
                        resultAcquisitionDates) {

                    boolean hasValidatedOutput =
                            outputFiles.stream()
                                    .anyMatch(file ->
                                            file.isSoilMoistureResult()
                                                    && file.validated()
                                                    && resultDate.equals(
                                                    file.acquisitionDate()
                                            )
                                    );

                    if (!hasValidatedOutput) {

                        throw new IllegalArgumentException(
                                "Result date has no validated "
                                        + "soil moisture output."
                        );
                    }
                }
            }
        }

        public int getSarAcquisitionCount() {

            return sarAcquisitionDates.size();
        }

        public int getDryAcquisitionCount() {

            return dryAcquisitionDates.size();
        }

        public int getResultAcquisitionCount() {

            return resultAcquisitionDates.size();
        }

        public boolean isSuccessful() {

            return status == ProcessingStatus.COMPLETED;
        }

        public boolean hasValidatedResults() {

            return outputFiles.stream()
                    .anyMatch(file ->
                            file.isSoilMoistureResult()
                                    && file.validated()
                    );
        }

        public Long getDurationMs() {

            return calculateDuration(
                    startedAt,
                    completedAt
            );
        }
    }

    private final String executionId;

    private final String processingAttemptId;

    private final Long aoiId;

    private final String aoiCode;

    private final SatelliteMission satelliteMission;

    private final LocalDate targetDate;

    private final LocalDate historicalStartDate;

    private final LocalDate historicalEndDate;

    private final int minimumDryAcquisitions;

    private final ProcessingStatus status;

    private final String imageReference;

    private final String imageId;

    private final String algorithmVersion;

    private final String resultManifestPath;

    private final Instant requestedAt;

    private final Instant startedAt;

    private final Instant completedAt;

    private final Instant validatedAt;

    private final List<TrackProcessingResult> trackResults;

    private final List<OutputFile> additionalOutputFiles;

    private final InSAR4SMContainerResult containerResult;

    private final String errorMessage;

    public InSAR4SMProcessingResult(

            String executionId,

            String processingAttemptId,

            Long aoiId,

            String aoiCode,

            SatelliteMission satelliteMission,

            LocalDate targetDate,

            LocalDate historicalStartDate,

            LocalDate historicalEndDate,

            int minimumDryAcquisitions,

            ProcessingStatus status,

            String imageReference,

            String imageId,

            String algorithmVersion,

            String resultManifestPath,

            Instant requestedAt,

            Instant startedAt,

            Instant completedAt,

            Instant validatedAt,

            List<TrackProcessingResult> trackResults,

            List<OutputFile> additionalOutputFiles,

            InSAR4SMContainerResult containerResult,

            String errorMessage) {

        this.executionId = requireText(
                executionId,
                "Execution ID"
        );

        this.processingAttemptId = requireText(
                processingAttemptId,
                "Processing attempt ID"
        );

        this.aoiId = aoiId;

        this.aoiCode = requireText(
                aoiCode,
                "AOI code"
        );

        this.satelliteMission =
                Objects.requireNonNull(satelliteMission);

        this.targetDate =
                Objects.requireNonNull(targetDate);

        this.historicalStartDate =
                Objects.requireNonNull(historicalStartDate);

        this.historicalEndDate =
                Objects.requireNonNull(historicalEndDate);

        this.minimumDryAcquisitions =
                minimumDryAcquisitions;

        this.status =
                Objects.requireNonNull(status);

        this.imageReference = imageReference;

        this.imageId = imageId;

        this.algorithmVersion = algorithmVersion;

        this.resultManifestPath = resultManifestPath;

        this.requestedAt =
                Objects.requireNonNull(requestedAt);

        this.startedAt = startedAt;

        this.completedAt =
                Objects.requireNonNull(completedAt);

        this.validatedAt = validatedAt;

        this.trackResults = List.copyOf(
                Objects.requireNonNull(trackResults)
        );

        this.additionalOutputFiles = List.copyOf(
                Objects.requireNonNull(additionalOutputFiles)
        );

        this.containerResult = containerResult;

        this.errorMessage = errorMessage;

        validateResult();
    }

    public String getExecutionId() {
        return executionId;
    }

    public String getProcessingAttemptId() {
        return processingAttemptId;
    }

    public Long getAoiId() {
        return aoiId;
    }

    public String getAoiCode() {
        return aoiCode;
    }

    public SatelliteMission getSatelliteMission() {
        return satelliteMission;
    }

    public LocalDate getTargetDate() {
        return targetDate;
    }

    public LocalDate getHistoricalStartDate() {
        return historicalStartDate;
    }

    public LocalDate getHistoricalEndDate() {
        return historicalEndDate;
    }

    public int getMinimumDryAcquisitions() {
        return minimumDryAcquisitions;
    }

    public ProcessingStatus getStatus() {
        return status;
    }

    public String getImageReference() {
        return imageReference;
    }

    public String getImageId() {
        return imageId;
    }

    public String getAlgorithmVersion() {
        return algorithmVersion;
    }

    public String getResultManifestPath() {
        return resultManifestPath;
    }

    public Instant getRequestedAt() {
        return requestedAt;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getCompletedAt() {
        return completedAt;
    }

    public Instant getValidatedAt() {
        return validatedAt;
    }

    public List<TrackProcessingResult> getTrackResults() {
        return trackResults;
    }

    public List<OutputFile> getAdditionalOutputFiles() {
        return additionalOutputFiles;
    }

    public InSAR4SMContainerResult getContainerResult() {
        return containerResult;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public boolean isSuccessful() {

        return status == ProcessingStatus.COMPLETED;
    }

    public boolean isPartiallyCompleted() {

        return status
                == ProcessingStatus.PARTIALLY_COMPLETED;
    }

    public boolean isFailed() {

        return status == ProcessingStatus.FAILED

                || status
                == ProcessingStatus.VALIDATION_FAILED;
    }

    public boolean isCancelled() {

        return status == ProcessingStatus.CANCELLED;
    }

    public boolean isInsufficientData() {

        return status
                == ProcessingStatus.INSUFFICIENT_DATA;
    }

    public int getTotalTrackCount() {

        return trackResults.size();
    }

    public long getCompletedTrackCount() {

        return trackResults.stream()
                .filter(TrackProcessingResult::isSuccessful)
                .count();
    }

    public long getFailedTrackCount() {

        return trackResults.stream()
                .filter(track ->

                        track.status()
                                == ProcessingStatus.FAILED

                                || track.status()
                                == ProcessingStatus.VALIDATION_FAILED

                )
                .count();
    }

    public List<Instant> getAllSarAcquisitionDates() {

        return trackResults.stream()
                .flatMap(track ->
                        track.sarAcquisitionDates().stream()
                )
                .distinct()
                .sorted()
                .toList();
    }

    public List<Instant> getAllDryAcquisitionDates() {

        return trackResults.stream()
                .flatMap(track ->
                        track.dryAcquisitionDates().stream()
                )
                .distinct()
                .sorted()
                .toList();
    }

    public List<Instant> getAllResultAcquisitionDates() {

        return trackResults.stream()
                .flatMap(track ->
                        track.resultAcquisitionDates().stream()
                )
                .distinct()
                .sorted()
                .toList();
    }

    public Instant getEarliestResultAcquisitionDate() {

        return getAllResultAcquisitionDates()
                .stream()
                .findFirst()
                .orElse(null);
    }

    public Instant getLatestResultAcquisitionDate() {

        return getAllResultAcquisitionDates()
                .stream()
                .max(Instant::compareTo)
                .orElse(null);
    }

    public List<OutputFile> getAllOutputFiles() {

        return java.util.stream.Stream.concat(

                        trackResults.stream()
                                .flatMap(track ->
                                        track.outputFiles().stream()
                                ),

                        additionalOutputFiles.stream()
                )
                .distinct()
                .toList();
    }

    public List<OutputFile> getSoilMoistureOutputFiles() {

        return getAllOutputFiles()
                .stream()
                .filter(OutputFile::isSoilMoistureResult)
                .toList();
    }

    public List<OutputFile> getValidatedSoilMoistureFiles() {

        return getSoilMoistureOutputFiles()
                .stream()
                .filter(OutputFile::validated)
                .toList();
    }

    public int getOutputFileCount() {

        return getAllOutputFiles().size();
    }

    public int getSoilMoistureOutputCount() {

        return getSoilMoistureOutputFiles().size();
    }

    public boolean hasValidatedResults() {

        return !getValidatedSoilMoistureFiles()
                .isEmpty();
    }

    public long getKnownOutputSizeBytes() {

        return getAllOutputFiles()
                .stream()
                .filter(file ->
                        file.sizeBytes() != null
                )
                .mapToLong(OutputFile::sizeBytes)
                .sum();
    }

    public Long getProcessingDurationMs() {

        return calculateDuration(
                startedAt,
                completedAt
        );
    }

    public Long getTotalDurationMs() {

        return calculateDuration(
                requestedAt,
                completedAt
        );
    }

    private void validateResult() {

        if (aoiId != null && aoiId <= 0) {

            throw new IllegalArgumentException(
                    "AOI ID must be positive."
            );
        }

        if (!aoiCode.matches("AOI-\\d+-\\d+")) {

            throw new IllegalArgumentException(
                    "Invalid AOI code."
            );
        }

        if (minimumDryAcquisitions
                < InSAR4SMExecutionConfiguration.MIN_DRY_ACQUISITIONS

                || minimumDryAcquisitions
                > InSAR4SMExecutionConfiguration
                .MAX_MINIMUM_DRY_ACQUISITIONS) {

            throw new IllegalArgumentException(
                    "Minimum dry acquisitions "
                            + "must be between 2 and 5."
            );
        }

        if (historicalStartDate.isAfter(
                historicalEndDate)) {

            throw new IllegalArgumentException(
                    "Invalid historical processing period."
            );
        }

        if (!historicalEndDate.equals(targetDate)) {

            throw new IllegalArgumentException(
                    "Historical search end date "
                            + "must match the target date."
            );
        }

        validateChronology(
                requestedAt,
                startedAt
        );

        validateChronology(
                requestedAt,
                completedAt
        );

        validateChronology(
                startedAt,
                completedAt
        );

        validateChronology(
                completedAt,
                validatedAt
        );

        Set<String> trackIds = new HashSet<>();

        for (TrackProcessingResult track : trackResults) {

            if (!trackIds.add(track.trackId())) {

                throw new IllegalArgumentException(
                        "Duplicate track processing result."
                );
            }

            if (track.isSuccessful()
                    || track.status()
                    == ProcessingStatus.PARTIALLY_COMPLETED) {

                if (track.getDryAcquisitionCount()
                        < minimumDryAcquisitions) {

                    throw new IllegalArgumentException(
                            "Processed track contains "
                                    + "insufficient dry acquisitions."
                    );
                }
            }

            for (Instant acquisitionDate :
                    track.sarAcquisitionDates()) {

                LocalDate observationDate =
                        acquisitionDate.atZone(
                                java.time.ZoneOffset.UTC
                        ).toLocalDate();

                if (observationDate.isBefore(
                        historicalStartDate)

                        || observationDate.isAfter(
                        historicalEndDate)) {

                    throw new IllegalArgumentException(
                            "SAR acquisition date is outside "
                                    + "the historical period."
                    );
                }
            }
        }

        if (status == ProcessingStatus.COMPLETED) {

            if (trackResults.isEmpty()
                    || !trackResults.stream()
                    .allMatch(
                            TrackProcessingResult::isSuccessful
                    )) {

                throw new IllegalArgumentException(
                        "Completed processing requires "
                                + "all tracks to complete successfully."
                );
            }

            if (containerResult == null
                    || !containerResult.isSuccessful()) {

                throw new IllegalArgumentException(
                        "Completed processing requires "
                                + "successful container execution."
                );
            }
        }

        if (status == ProcessingStatus.COMPLETED

                || status
                == ProcessingStatus.PARTIALLY_COMPLETED) {

            Objects.requireNonNull(
                    startedAt,
                    "Processing start timestamp is required."
            );

            Objects.requireNonNull(
                    validatedAt,
                    "Result validation timestamp is required."
            );

            requireText(
                    imageId,
                    "Python image ID"
            );

            requireText(
                    resultManifestPath,
                    "Result manifest path"
            );

            if (!hasValidatedResults()) {

                throw new IllegalArgumentException(
                        "No validated soil moisture "
                                + "results were produced."
                );
            }
        }

        if (containerResult != null) {

            if (!executionId.equals(
                    containerResult.getExecutionId())) {

                throw new IllegalArgumentException(
                        "Container execution ID mismatch."
                );
            }

            if (imageId != null
                    && containerResult.getImageId() != null

                    && !imageId.equals(
                    containerResult.getImageId())) {

                throw new IllegalArgumentException(
                        "Container image ID mismatch."
                );
            }
        }
    }

    private static List<Instant> normalizeDates(
            List<Instant> dates) {

        return Objects.requireNonNull(dates)
                .stream()
                .map(Objects::requireNonNull)
                .distinct()
                .sorted()
                .toList();
    }

    private static void validateChronology(
            Instant start,
            Instant end) {

        if (start != null
                && end != null
                && end.isBefore(start)) {

            throw new IllegalArgumentException(
                    "Invalid processing timestamp sequence."
            );
        }
    }

    private static Long calculateDuration(
            Instant start,
            Instant end) {

        if (start == null || end == null) {

            return null;
        }

        return Duration.between(
                start,
                end
        ).toMillis();
    }

    private static String requireText(
            String value,
            String fieldName) {

        if (value == null || value.isBlank()) {

            throw new IllegalArgumentException(
                    fieldName + " is required."
            );
        }

        return value;
    }

    @Override
    public String toString() {

        return "InSAR4SMProcessingResult{" +

                "executionId='" + executionId + '\'' +

                ", processingAttemptId='"
                + processingAttemptId + '\'' +

                ", aoiId=" + aoiId +

                ", aoiCode='" + aoiCode + '\'' +

                ", satelliteMission=" + satelliteMission +

                ", targetDate=" + targetDate +

                ", status=" + status +

                ", trackCount=" + getTotalTrackCount() +

                ", outputFileCount=" + getOutputFileCount() +

                ", startedAt=" + startedAt +

                ", completedAt=" + completedAt +

                ", validatedAt=" + validatedAt +

                '}';
    }
}