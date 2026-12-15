package InSAR4SMCore.InSAR4SMExecution.Acquisition;

import InSAR4SMCore.InSAR4SMExecution.Authentication
        .InSAR4SMAuthenticationService;
import InSAR4SMCore.InSAR4SMExecution.Authentication
        .InSAR4SMCredentials;
import InSAR4SMCore.InSAR4SMExecution.Communication
        .InSAR4SMContainerConfiguration;
import InSAR4SMCore.InSAR4SMExecution.Communication
        .InSAR4SMContainerResult;
import InSAR4SMCore.InSAR4SMExecution.Communication
        .InSAR4SMContainerService;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;

@Service
public class ERA5ExecutionService {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(ERA5ExecutionService.class);

    private static final DateTimeFormatter PYTHON_DATE_FORMAT =
            DateTimeFormatter
                    .ofPattern("yyyyMMdd'T'HHmmss")
                    .withZone(ZoneOffset.UTC);

    private final InSAR4SMContainerService containerService;

    private final InSAR4SMContainerConfiguration configuration;

    private final InSAR4SMAuthenticationService authenticationService;

    public ERA5ExecutionService(
            InSAR4SMContainerService containerService,
            InSAR4SMContainerConfiguration configuration,
            InSAR4SMAuthenticationService authenticationService) {

        this.containerService = containerService;
        this.configuration = configuration;
        this.authenticationService = authenticationService;
    }

    public InSAR4SMContainerResult execute(
            String aoiCode,
            LocalDate startDate,
            LocalDate endDate,
            UUID authenticationSessionId) {

        return execute(
                UUID.randomUUID().toString(),
                aoiCode,
                startDate,
                endDate,
                null,
                authenticationSessionId,
                message -> {}
        );
    }

    public InSAR4SMContainerResult execute(
            String executionId,
            String aoiCode,
            LocalDate startDate,
            LocalDate endDate,
            String pinnedImageId,
            UUID authenticationSessionId,
            Consumer<String> logConsumer) {

        validateDateRange(startDate, endDate);

        Instant startDateTime =
                startDate.atStartOfDay()
                        .toInstant(ZoneOffset.UTC);

        Instant endDateTime =
                endDate.atTime(23, 59, 59)
                        .toInstant(ZoneOffset.UTC);

        Instant now = Instant.now()
                .truncatedTo(ChronoUnit.SECONDS);

        if (endDateTime.isAfter(now)) {

            endDateTime = now;
        }

        return execute(
                executionId,
                aoiCode,
                startDateTime,
                endDateTime,
                pinnedImageId,
                authenticationSessionId,
                logConsumer
        );
    }

    public InSAR4SMContainerResult execute(
            String executionId,
            String aoiCode,
            Instant startDateTime,
            Instant endDateTime,
            String pinnedImageId,
            UUID authenticationSessionId,
            Consumer<String> logConsumer) {

        validateAoiCode(aoiCode);

        validateDateTimeRange(
                startDateTime,
                endDateTime
        );

        Objects.requireNonNull(
                logConsumer,
                "Log consumer is required."
        );

        validateAuthenticationSession(
                authenticationSessionId
        );

        startDateTime = startDateTime
                .truncatedTo(ChronoUnit.SECONDS);

        endDateTime = endDateTime
                .truncatedTo(ChronoUnit.SECONDS);

        if (!startDateTime.isBefore(endDateTime)) {

            throw new IllegalArgumentException(
                    "ERA5 period must remain valid at second precision."
            );
        }

        String pythonStartDate =
                PYTHON_DATE_FORMAT.format(startDateTime);

        String pythonEndDate =
                PYTHON_DATE_FORMAT.format(endDateTime);

        LOGGER.info(
                "ERA5 acquisition requested for AOI {}. "
                        + "Period: {} to {}. Execution ID: {}",
                aoiCode,
                startDateTime,
                endDateTime,
                executionId
        );

        List<String> arguments = List.of(
                "era5",
                "--aoi",
                aoiCode,
                "--start",
                pythonStartDate,
                "--end",
                pythonEndDate
        );

        InSAR4SMCredentials credentials =
                authenticationService.getCredentials(
                        authenticationSessionId
                );

        try {

            InSAR4SMContainerResult result =
                    containerService.executeAuthenticated(
                            executionId,
                            arguments,
                            pinnedImageId,
                            logConsumer,
                            credentials.getNasaUsername(),
                            credentials.getNasaPassword(),
                            credentials.getCopernicusApiToken()
                    );

            logExecutionResult(
                    aoiCode,
                    result
            );

            return result;

        } finally {

            credentials.clear();
        }
    }

    private void logExecutionResult(
            String aoiCode,
            InSAR4SMContainerResult result) {

        if (result.isSuccessful()) {

            LOGGER.info(
                    "ERA5 acquisition completed for AOI {} "
                            + "at {}. Duration: {} ms.",
                    aoiCode,
                    result.getCompletedAt(),
                    result.getExecutionDurationMs()
            );

        } else if (result.isCancelled()) {

            LOGGER.info(
                    "ERA5 acquisition cancelled for AOI {}.",
                    aoiCode
            );

        } else if (result.isCredentialsRequired()) {

            LOGGER.warn(
                    "Provider credentials are required "
                            + "for ERA5 acquisition of AOI {}.",
                    aoiCode
            );

        } else if (result.isAuthenticationFailed()) {

            LOGGER.warn(
                    "Provider authentication failed "
                            + "during ERA5 acquisition of AOI {}.",
                    aoiCode
            );

        } else if (result.isNoData()) {

            LOGGER.info(
                    "No ERA5 data returned for AOI {}.",
                    aoiCode
            );

        } else {

            LOGGER.warn(
                    "ERA5 acquisition failed for AOI {}. "
                            + "Exit code: {}.",
                    aoiCode,
                    result.getExitCode()
            );
        }
    }

    public String getAoiFilePath(String aoiCode) {

        validateAoiCode(aoiCode);

        return configuration.getAoiDirectory()
                + "/"
                + aoiCode
                + "/aoi.geojson";
    }

    public String getEra5DirectoryPath(String aoiCode) {

        validateAoiCode(aoiCode);

        return configuration.getEra5Directory()
                + "/"
                + aoiCode;
    }

    public List<String> getRequiredEra5Variables() {

        return List.of(
                "volumetric_soil_water_layer_1",
                "total_precipitation",
                "skin_temperature"
        );
    }

    public boolean cancelExecution(String executionId) {

        return containerService.cancelExecution(
                executionId
        );
    }

    public boolean isExecutionActive(String executionId) {

        return containerService.isExecutionActive(
                executionId
        );
    }

    private void validateAuthenticationSession(
            UUID authenticationSessionId) {

        if (authenticationSessionId == null) {

            throw new IllegalArgumentException(
                    "Authentication session ID is required."
            );
        }

        if (!authenticationService.sessionExists(
                authenticationSessionId)) {

            throw new IllegalStateException(
                    "Authentication session does not exist."
            );
        }

        if (!authenticationService.hasCredentials(
                authenticationSessionId)) {

            throw new IllegalStateException(
                    "Provider credentials are required."
            );
        }
    }

    private void validateAoiCode(String aoiCode) {

        if (aoiCode == null
                || !aoiCode.matches("AOI-\\d+-\\d+")) {

            throw new IllegalArgumentException(
                    "Invalid AOI code."
            );
        }
    }

    private void validateDateRange(
            LocalDate startDate,
            LocalDate endDate) {

        if (startDate == null || endDate == null) {

            throw new IllegalArgumentException(
                    "ERA5 start and end dates are required."
            );
        }

        if (startDate.isAfter(endDate)) {

            throw new IllegalArgumentException(
                    "ERA5 start date cannot be after end date."
            );
        }

        LocalDate currentDate =
                LocalDate.now(ZoneOffset.UTC);

        if (endDate.isAfter(currentDate)) {

            throw new IllegalArgumentException(
                    "ERA5 end date cannot be in the future."
            );
        }
    }

    private void validateDateTimeRange(
            Instant startDateTime,
            Instant endDateTime) {

        if (startDateTime == null
                || endDateTime == null) {

            throw new IllegalArgumentException(
                    "ERA5 start and end timestamps are required."
            );
        }

        if (!startDateTime.isBefore(endDateTime)) {

            throw new IllegalArgumentException(
                    "ERA5 start timestamp must precede end timestamp."
            );
        }

        if (endDateTime.isAfter(Instant.now())) {

            throw new IllegalArgumentException(
                    "ERA5 end timestamp cannot be in the future."
            );
        }
    }

    public InSAR4SMContainerResult acquireBatch(
            String executionId, UUID batchId, String aoiCode,
            String batchAoiFile, Instant start, Instant end,
            String pinnedImageId, UUID authenticationSessionId,
            Consumer<String> logConsumer) {

        validateAuthenticationSession(authenticationSessionId);
        Objects.requireNonNull(logConsumer, "Log consumer is required.");
        java.nio.file.Path root = java.nio.file.Path.of(
                configuration.getContainerDataDirectory()).normalize();
        java.nio.file.Path path = java.nio.file.Path.of(
                Objects.requireNonNull(batchAoiFile, "Batch AOI file is required."));
        if (!path.isAbsolute() || !path.equals(path.normalize())
                || !path.startsWith(root) || path.equals(root)
                || !path.toString().endsWith(".geojson")) {
            throw new IllegalArgumentException("Invalid batch AOI file path.");
        }
        List<String> arguments = new java.util.ArrayList<>(batchArguments(
                "era5-batch-acquire", batchId, aoiCode, start, end));
        arguments.add("--batch-aoi-file");
        arguments.add(batchAoiFile);
        InSAR4SMCredentials credentials = authenticationService.getCredentials(
                authenticationSessionId);
        try {
            InSAR4SMContainerResult result = containerService.executeAuthenticated(
                    executionId, arguments, pinnedImageId, logConsumer,
                    credentials.getNasaUsername(), credentials.getNasaPassword(),
                    credentials.getCopernicusApiToken());
            logExecutionResult(aoiCode, result);
            return result;
        } finally {
            credentials.clear();
        }
    }

    public InSAR4SMContainerResult assessBatchCoverage(
            String executionId, UUID batchId, String aoiCode,
            Instant start, Instant end, String pinnedImageId,
            Consumer<String> logConsumer) {
        return containerService.execute(executionId, batchArguments(
                        "era5-batch-coverage", batchId, aoiCode, start, end),
                pinnedImageId, Objects.requireNonNull(logConsumer));
    }

    public InSAR4SMContainerResult executeFromBatch(
            String executionId, UUID batchId, String aoiCode,
            Instant start, Instant end, String pinnedImageId,
            Consumer<String> logConsumer) {
        return containerService.execute(executionId, batchArguments(
                        "era5-batch-local", batchId, aoiCode, start, end),
                pinnedImageId, Objects.requireNonNull(logConsumer));
    }

    private List<String> batchArguments(String operation, UUID batchId,
                                        String aoiCode, Instant start, Instant end) {
        Objects.requireNonNull(batchId, "Batch ID is required.");
        validateAoiCode(aoiCode);
        validateDateTimeRange(start, end);
        start = start.truncatedTo(ChronoUnit.SECONDS);
        end = end.truncatedTo(ChronoUnit.SECONDS);
        if (!start.isBefore(end)) {
            throw new IllegalArgumentException(
                    "ERA5 period must remain valid at second precision.");
        }
        return List.of(operation, "--aoi", aoiCode,
                "--batch-id", batchId.toString(),
                "--start", PYTHON_DATE_FORMAT.format(start),
                "--end", PYTHON_DATE_FORMAT.format(end));
    }

    public String getBatchEra5DirectoryPath(UUID batchId) {
        return configuration.getEra5BatchesDirectory() + "/"
                + Objects.requireNonNull(batchId, "Batch ID is required.");
    }

    public String getBatchEra5FilePath(UUID batchId) {
        return getBatchEra5DirectoryPath(batchId) + "/ERA5/merged_ERA5.nc";
    }

    public String getManagementBatchEra5DirectoryPath(UUID batchId) {
        return configuration.getManagementEra5BatchesDirectory() + "/"
                + Objects.requireNonNull(batchId, "Batch ID is required.");
    }

    public String getManagementBatchEra5FilePath(UUID batchId) {
        return getManagementBatchEra5DirectoryPath(batchId) + "/ERA5/merged_ERA5.nc";
    }
}
