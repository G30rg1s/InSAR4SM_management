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
import InSAR4SMCore.InSAR4SMExecution.Configuration
        .InSAR4SMExecutionConfiguration;
import InSAR4SMCore.InSAR4SMExecution.Configuration
        .InSAR4SMExecutionConfiguration.SatelliteMission;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.ArrayList;
import java.nio.file.Path;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;

@Service
public class SARExecutionService {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(SARExecutionService.class);

    private static final DateTimeFormatter PYTHON_DATE_FORMAT =
            DateTimeFormatter
                    .ofPattern("yyyyMMdd'T'HHmmss")
                    .withZone(ZoneOffset.UTC);

    private static final int MINIMUM_MARGIN_METERS = 125;

    private final InSAR4SMContainerService containerService;

    private final InSAR4SMContainerConfiguration configuration;

    private final InSAR4SMAuthenticationService authenticationService;

    public SARExecutionService(
            InSAR4SMContainerService containerService,
            InSAR4SMContainerConfiguration configuration,
            InSAR4SMAuthenticationService authenticationService) {

        this.containerService = containerService;
        this.configuration = configuration;
        this.authenticationService = authenticationService;
    }

    public InSAR4SMContainerResult execute(
            String aoiCode,
            SatelliteMission satelliteMission,
            LocalDate startDate,
            LocalDate endDate,
            int marginMeters,
            int minimumTotalAcquisitions,
            UUID authenticationSessionId) {

        return execute(
                UUID.randomUUID().toString(),
                aoiCode,
                satelliteMission,
                startDate,
                endDate,
                marginMeters,
                minimumTotalAcquisitions,
                null,
                authenticationSessionId,
                message -> {}
        );
    }

    public InSAR4SMContainerResult execute(
            String executionId,
            String aoiCode,
            SatelliteMission satelliteMission,
            LocalDate startDate,
            LocalDate endDate,
            int marginMeters,
            int minimumTotalAcquisitions,
            String pinnedImageId,
            UUID authenticationSessionId,
            Consumer<String> logConsumer) {

        validateDateRange(
                startDate,
                endDate
        );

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
                satelliteMission,
                startDateTime,
                endDateTime,
                marginMeters,
                minimumTotalAcquisitions,
                pinnedImageId,
                authenticationSessionId,
                logConsumer
        );
    }

    public InSAR4SMContainerResult execute(
            String executionId,
            String aoiCode,
            SatelliteMission satelliteMission,
            Instant startDateTime,
            Instant endDateTime,
            int marginMeters,
            int minimumTotalAcquisitions,
            String pinnedImageId,
            UUID authenticationSessionId,
            Consumer<String> logConsumer) {

        validateAoiCode(aoiCode);

        validateSatelliteMission(satelliteMission);

        validateDateTimeRange(
                startDateTime,
                endDateTime
        );

        validateMarginMeters(marginMeters);

        validateMinimumTotalAcquisitions(
                minimumTotalAcquisitions
        );

        validateAuthenticationSession(
                authenticationSessionId
        );

        Objects.requireNonNull(
                logConsumer,
                "Log consumer is required."
        );

        startDateTime = startDateTime
                .truncatedTo(ChronoUnit.SECONDS);

        endDateTime = endDateTime
                .truncatedTo(ChronoUnit.SECONDS);

        if (!startDateTime.isBefore(endDateTime)) {

            throw new IllegalArgumentException(
                    "SAR period must remain valid at second precision."
            );
        }

        String sensor = resolvePythonSensor(
                satelliteMission
        );

        String pythonStartDate =
                PYTHON_DATE_FORMAT.format(startDateTime);

        String pythonEndDate =
                PYTHON_DATE_FORMAT.format(endDateTime);

        LOGGER.info(
                "SAR acquisition requested for AOI {} "
                        + "using {}. Period: {} to {}. "
                        + "Minimum total acquisitions: {}. "
                        + "Execution ID: {}",
                aoiCode,
                satelliteMission,
                startDateTime,
                endDateTime,
                minimumTotalAcquisitions,
                executionId
        );

        List<String> arguments = List.of(
                "sar",
                "--aoi",
                aoiCode,
                "--sensor",
                sensor,
                "--start",
                pythonStartDate,
                "--end",
                pythonEndDate,
                "--margin-m",
                String.valueOf(marginMeters),
                "--min-acquisitions",
                String.valueOf(minimumTotalAcquisitions)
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
                    satelliteMission,
                    result
            );

            return result;

        } finally {

            credentials.clear();
        }
    }

    private void logExecutionResult(
            String aoiCode,
            SatelliteMission satelliteMission,
            InSAR4SMContainerResult result) {

        if (result.isSuccessful()) {

            LOGGER.info(
                    "SAR acquisition completed for AOI {} "
                            + "using {} at {}. Duration: {} ms.",
                    aoiCode,
                    satelliteMission,
                    result.getCompletedAt(),
                    result.getExecutionDurationMs()
            );

        } else if (result.isCancelled()) {

            LOGGER.info(
                    "SAR acquisition cancelled for AOI {} "
                            + "using {}.",
                    aoiCode,
                    satelliteMission
            );

        } else if (result.isCredentialsRequired()) {

            LOGGER.warn(
                    "Provider credentials are required "
                            + "for SAR acquisition of AOI {} "
                            + "using {}.",
                    aoiCode,
                    satelliteMission
            );

        } else if (result.isAuthenticationFailed()) {

            LOGGER.warn(
                    "Provider authentication failed "
                            + "during SAR acquisition of AOI {} "
                            + "using {}.",
                    aoiCode,
                    satelliteMission
            );

        } else if (isNoData(result)) {

            LOGGER.info(
                    "No compatible SAR stacks found "
                            + "for AOI {} using {}.",
                    aoiCode,
                    satelliteMission
            );

        } else {

            LOGGER.warn(
                    "SAR acquisition failed for AOI {} "
                            + "using {}. Exit code: {}.",
                    aoiCode,
                    satelliteMission,
                    result.getExitCode()
            );
        }
    }

    public String resolvePythonSensor(
            SatelliteMission satelliteMission) {

        validateSatelliteMission(satelliteMission);

        return "NISAR";
    }

    public String resolvePolarization(
            SatelliteMission satelliteMission) {

        validateSatelliteMission(satelliteMission);

        return "HH";
    }

    public String getAoiFilePath(String aoiCode) {

        validateAoiCode(aoiCode);

        return configuration.getAoiDirectory()
                + "/"
                + aoiCode
                + "/aoi.geojson";
    }

    public String getDemFilePath(String aoiCode) {

        validateAoiCode(aoiCode);

        return configuration.getDemDirectory()
                + "/"
                + aoiCode
                + "/dem.tif";
    }

    public String getSarDirectoryPath(
            String aoiCode,
            SatelliteMission satelliteMission) {

        validateAoiCode(aoiCode);

        return configuration.getSarDirectory()
                + "/"
                + aoiCode
                + "/"
                + resolvePythonSensor(satelliteMission);
    }

    public String getSarWorkspacePath(
            String aoiCode,
            SatelliteMission satelliteMission,
            Instant startDateTime,
            Instant endDateTime,
            int marginMeters,
            int minimumTotalAcquisitions) {

        validateDateTimeRange(
                startDateTime,
                endDateTime
        );

        validateMarginMeters(marginMeters);

        validateMinimumTotalAcquisitions(
                minimumTotalAcquisitions
        );

        startDateTime = startDateTime
                .truncatedTo(ChronoUnit.SECONDS);

        endDateTime = endDateTime
                .truncatedTo(ChronoUnit.SECONDS);

        if (!startDateTime.isBefore(endDateTime)) {

            throw new IllegalArgumentException(
                    "Invalid SAR workspace period."
            );
        }

        return getSarDirectoryPath(
                aoiCode,
                satelliteMission
        )
                + "/"
                + PYTHON_DATE_FORMAT.format(startDateTime)
                + "_"
                + PYTHON_DATE_FORMAT.format(endDateTime)
                + "_m"
                + marginMeters
                + "_n"
                + minimumTotalAcquisitions;
    }

    public boolean isNoData(
            InSAR4SMContainerResult result) {

        return result != null
                && !result.isCancelled()
                && result.isNoData();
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

    private void validateSatelliteMission(
            SatelliteMission satelliteMission) {

        if (satelliteMission != SatelliteMission.NISAR) {

            throw new IllegalArgumentException(
                    "Only NISAR is supported."
            );
        }
    }

    private void validateMarginMeters(int marginMeters) {

        if (marginMeters < MINIMUM_MARGIN_METERS) {

            throw new IllegalArgumentException(
                    "SAR margin must be at least "
                            + MINIMUM_MARGIN_METERS
                            + " meters."
            );
        }
    }

    private void validateMinimumTotalAcquisitions(
            int minimumTotalAcquisitions) {

        if (minimumTotalAcquisitions < 1) {

            throw new IllegalArgumentException(
                    "Minimum total SAR acquisitions "
                            + "must be at least one."
            );
        }
    }

    private void validateDateRange(
            LocalDate startDate,
            LocalDate endDate) {

        if (startDate == null || endDate == null) {

            throw new IllegalArgumentException(
                    "SAR start and end dates are required."
            );
        }

        if (startDate.isAfter(endDate)) {

            throw new IllegalArgumentException(
                    "SAR start date cannot be after end date."
            );
        }

        if (endDate.isAfter(
                LocalDate.now(ZoneOffset.UTC))) {

            throw new IllegalArgumentException(
                    "SAR end date cannot be in the future."
            );
        }
    }

    private void validateDateTimeRange(
            Instant startDateTime,
            Instant endDateTime) {

        if (startDateTime == null
                || endDateTime == null) {

            throw new IllegalArgumentException(
                    "SAR start and end timestamps are required."
            );
        }

        if (!startDateTime.isBefore(endDateTime)) {

            throw new IllegalArgumentException(
                    "SAR start timestamp must precede end timestamp."
            );
        }

        if (endDateTime.isAfter(Instant.now())) {

            throw new IllegalArgumentException(
                    "SAR end timestamp cannot be in the future."
            );
        }
    }

    public InSAR4SMContainerResult acquireBatch(
            String executionId, UUID batchId, String aoiCode,
            String batchAoiFile, Instant start, Instant end,
            int marginMeters, int minimumTotalAcquisitions,
            String pinnedImageId, UUID authenticationSessionId,
            Consumer<String> logConsumer) {

        List<String> arguments = batchArguments("nisar-batch-acquire",
                batchId, aoiCode, start, end, marginMeters,
                minimumTotalAcquisitions);
        arguments.addAll(List.of("--batch-aoi-file",
                validateSharedFile(batchAoiFile, ".geojson")));
        validateAuthenticationSession(authenticationSessionId);
        Objects.requireNonNull(logConsumer, "Log consumer is required.");
        InSAR4SMCredentials credentials =
                authenticationService.getCredentials(authenticationSessionId);
        try {
            return containerService.executeAuthenticated(executionId, arguments,
                    pinnedImageId, logConsumer, credentials.getNasaUsername(),
                    credentials.getNasaPassword(), credentials.getCopernicusApiToken());
        } finally {
            credentials.clear();
        }
    }

    public InSAR4SMContainerResult assessBatchCoverage(
            String executionId, UUID batchId, String aoiCode,
            Instant start, Instant end, int marginMeters,
            int minimumTotalAcquisitions, List<String> chipFiles,
            String pinnedImageId, Consumer<String> logConsumer) {

        return assessBatchCoverage(executionId, batchId, aoiCode, start, end,
                marginMeters, minimumTotalAcquisitions,
                InSAR4SMExecutionConfiguration.DEFAULT_MINIMUM_NISAR_COVERAGE_PERCENT,
                chipFiles, pinnedImageId, logConsumer);
    }

    public InSAR4SMContainerResult assessBatchCoverage(
            String executionId, UUID batchId, String aoiCode,
            Instant start, Instant end, int marginMeters,
            int minimumTotalAcquisitions, double minimumNisarCoveragePercent,
            List<String> chipFiles, String pinnedImageId,
            Consumer<String> logConsumer) {

        List<String> arguments = batchArguments("nisar-batch-coverage",
                batchId, aoiCode, start, end, marginMeters,
                minimumTotalAcquisitions);
        appendMinimumCoverage(arguments, minimumNisarCoveragePercent);
        appendChipFiles(arguments, batchId, chipFiles);
        return containerService.execute(executionId, arguments,
                pinnedImageId, Objects.requireNonNull(logConsumer));
    }

    public InSAR4SMContainerResult executeFromBatch(
            String executionId, UUID batchId, String aoiCode,
            Instant start, Instant end, int marginMeters,
            int minimumTotalAcquisitions, List<String> chipFiles,
            String demFile, String pinnedImageId,
            Consumer<String> logConsumer) {

        return executeFromBatch(executionId, batchId, aoiCode, start, end,
                marginMeters, minimumTotalAcquisitions,
                InSAR4SMExecutionConfiguration.DEFAULT_MINIMUM_NISAR_COVERAGE_PERCENT,
                chipFiles, demFile, pinnedImageId, logConsumer);
    }

    public InSAR4SMContainerResult executeFromBatch(
            String executionId, UUID batchId, String aoiCode,
            Instant start, Instant end, int marginMeters,
            int minimumTotalAcquisitions, double minimumNisarCoveragePercent,
            List<String> chipFiles, String demFile, String pinnedImageId,
            Consumer<String> logConsumer) {

        List<String> arguments = batchArguments("nisar-batch-local",
                batchId, aoiCode, start, end, marginMeters,
                minimumTotalAcquisitions);
        appendMinimumCoverage(arguments, minimumNisarCoveragePercent);
        appendChipFiles(arguments, batchId, chipFiles);
        arguments.addAll(List.of("--dem-file", validateSharedFile(demFile, ".tif")));
        return containerService.execute(executionId, arguments,
                pinnedImageId, Objects.requireNonNull(logConsumer));
    }

    public String getBatchSarDirectoryPath(UUID batchId) {
        return configuration.getSarBatchesDirectory() + "/"
                + Objects.requireNonNull(batchId, "Batch ID is required.");
    }

    public String getManagementBatchSarDirectoryPath(UUID batchId) {
        return configuration.getManagementSarBatchesDirectory() + "/"
                + Objects.requireNonNull(batchId, "Batch ID is required.");
    }

    public String getBatchChipDirectoryPath(UUID batchId) {
        return getBatchSarDirectoryPath(batchId) + "/chips";
    }

    public String getBatchSarWorkspacePath(
            UUID batchId, String aoiCode, Instant start, Instant end,
            int marginMeters, int minimumTotalAcquisitions) {
        return getSarWorkspacePath(aoiCode, SatelliteMission.NISAR,
                start, end, marginMeters, minimumTotalAcquisitions)
                + "_batch_" + Objects.requireNonNull(batchId);
    }

    private List<String> batchArguments(
            String operation, UUID batchId, String aoiCode,
            Instant start, Instant end, int marginMeters,
            int minimumTotalAcquisitions) {

        Objects.requireNonNull(batchId, "Batch ID is required.");
        validateAoiCode(aoiCode);
        validateDateTimeRange(start, end);
        validateMarginMeters(marginMeters);
        validateMinimumTotalAcquisitions(minimumTotalAcquisitions);
        start = start.truncatedTo(ChronoUnit.SECONDS);
        end = end.truncatedTo(ChronoUnit.SECONDS);
        if (!start.isBefore(end)) {
            throw new IllegalArgumentException("Invalid SAR period at second precision.");
        }
        return new ArrayList<>(List.of(operation, "--aoi", aoiCode,
                "--batch-id", batchId.toString(), "--sensor", "NISAR",
                "--start", PYTHON_DATE_FORMAT.format(start),
                "--end", PYTHON_DATE_FORMAT.format(end),
                "--margin-m", Integer.toString(marginMeters),
                "--min-acquisitions", Integer.toString(minimumTotalAcquisitions)));
    }

    /** The same AOI threshold must be used for coverage screening and local stacks. */
    private void appendMinimumCoverage(List<String> arguments,
                                       double minimumNisarCoveragePercent) {
        if (!InSAR4SMExecutionConfiguration.isValidMinimumNisarCoveragePercent(
                minimumNisarCoveragePercent)) {
            throw new IllegalArgumentException(
                    "Minimum NISAR AOI coverage must be a number in (0, 100].");
        }
        arguments.addAll(List.of("--min-coverage-percent",
                Double.toString(minimumNisarCoveragePercent)));
    }

    private void appendChipFiles(List<String> arguments, UUID batchId,
                                 List<String> chipFiles) {
        if (chipFiles == null || chipFiles.isEmpty()) {
            throw new IllegalArgumentException("Explicit batch chip files are required.");
        }
        Path directory = Path.of(getBatchChipDirectoryPath(batchId)).normalize();
        java.util.Set<String> unique = new java.util.LinkedHashSet<>();
        for (String chip : chipFiles) {
            String validated = validateSharedFile(chip, ".npz");
            if (!Path.of(validated).startsWith(directory) || !unique.add(validated)) {
                throw new IllegalArgumentException("Invalid or duplicate batch chip file.");
            }
        }
        arguments.add("--chip-files");
        arguments.addAll(unique);
    }

    private String validateSharedFile(String file, String suffix) {
        Path path = Path.of(Objects.requireNonNull(file, "File path is required."));
        Path root = Path.of(configuration.getContainerDataDirectory()).normalize();
        if (!path.isAbsolute() || !path.equals(path.normalize())
                || !path.startsWith(root) || path.equals(root)
                || !path.toString().equals(file) || !file.endsWith(suffix)) {
            throw new IllegalArgumentException("Invalid shared file path.");
        }
        return file;
    }
}
