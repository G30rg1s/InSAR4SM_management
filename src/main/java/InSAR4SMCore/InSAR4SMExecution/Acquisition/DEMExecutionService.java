package InSAR4SMCore.InSAR4SMExecution.Acquisition;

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
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;

@Service
public class DEMExecutionService {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(DEMExecutionService.class);

    private static final int MINIMUM_MARGIN_METERS = 125;

    private final InSAR4SMContainerService containerService;

    private final InSAR4SMContainerConfiguration configuration;

    public DEMExecutionService(
            InSAR4SMContainerService containerService,
            InSAR4SMContainerConfiguration configuration) {

        this.containerService = containerService;
        this.configuration = configuration;
    }

    public InSAR4SMContainerResult execute(String aoiCode) {

        return execute(
                UUID.randomUUID().toString(),
                aoiCode,
                null,
                message -> {}
        );
    }

    public InSAR4SMContainerResult execute(
            String executionId,
            String aoiCode,
            Consumer<String> logConsumer) {

        return execute(
                executionId,
                aoiCode,
                null,
                logConsumer
        );
    }

    public InSAR4SMContainerResult execute(
            String executionId,
            String aoiCode,
            String pinnedImageId,
            Consumer<String> logConsumer) {

        validateAoiCode(aoiCode);

        return executeOperation(
                executionId,
                aoiCode,
                List.of(
                        "dem",
                        "--aoi",
                        aoiCode
                ),
                pinnedImageId,
                logConsumer
        );
    }

    public InSAR4SMContainerResult acquireBatch(
            String executionId,
            UUID batchId,
            String aoiCode,
            String batchAoiFile,
            int marginMeters,
            String pinnedImageId,
            Consumer<String> logConsumer) {

        validateBatchInputs(
                batchId,
                aoiCode,
                marginMeters
        );

        validateBatchAoiFile(batchAoiFile);

        List<String> arguments = List.of(
                "dem-batch-acquire",
                "--aoi",
                aoiCode,
                "--batch-id",
                batchId.toString(),
                "--batch-aoi-file",
                batchAoiFile,
                "--margin-m",
                Integer.toString(marginMeters)
        );

        return executeOperation(
                executionId,
                aoiCode,
                arguments,
                pinnedImageId,
                logConsumer
        );
    }

    public InSAR4SMContainerResult assessBatchCoverage(
            String executionId,
            UUID batchId,
            String aoiCode,
            int marginMeters,
            String pinnedImageId,
            Consumer<String> logConsumer) {

        validateBatchInputs(
                batchId,
                aoiCode,
                marginMeters
        );

        List<String> arguments = List.of(
                "dem-batch-coverage",
                "--aoi",
                aoiCode,
                "--batch-id",
                batchId.toString(),
                "--margin-m",
                Integer.toString(marginMeters)
        );

        return executeOperation(
                executionId,
                aoiCode,
                arguments,
                pinnedImageId,
                logConsumer
        );
    }

    public InSAR4SMContainerResult executeFromBatch(
            String executionId,
            UUID batchId,
            String aoiCode,
            int marginMeters,
            String pinnedImageId,
            Consumer<String> logConsumer) {

        validateBatchInputs(
                batchId,
                aoiCode,
                marginMeters
        );

        List<String> arguments = List.of(
                "dem-batch-local",
                "--aoi",
                aoiCode,
                "--batch-id",
                batchId.toString(),
                "--margin-m",
                Integer.toString(marginMeters)
        );

        return executeOperation(
                executionId,
                aoiCode,
                arguments,
                pinnedImageId,
                logConsumer
        );
    }

    private InSAR4SMContainerResult executeOperation(
            String executionId,
            String aoiCode,
            List<String> arguments,
            String pinnedImageId,
            Consumer<String> logConsumer) {

        Objects.requireNonNull(
                logConsumer,
                "Log consumer is required."
        );

        String operation = arguments.getFirst();

        Instant requestedAt = Instant.now();

        LOGGER.info(
                "DEM operation {} requested for AOI {} "
                        + "at {}. Execution ID: {}",
                operation,
                aoiCode,
                requestedAt,
                executionId
        );

        InSAR4SMContainerResult result =
                containerService.execute(
                        executionId,
                        arguments,
                        pinnedImageId,
                        logConsumer
                );

        if (result.isSuccessful()) {

            LOGGER.info(
                    "DEM operation {} completed for AOI {} "
                            + "at {}. Duration: {} ms.",
                    operation,
                    aoiCode,
                    result.getCompletedAt(),
                    result.getExecutionDurationMs()
            );

        } else if (result.isCancelled()) {

            LOGGER.info(
                    "DEM operation {} cancelled for AOI {} "
                            + "at {}.",
                    operation,
                    aoiCode,
                    result.getCompletedAt()
            );

        } else {

            LOGGER.warn(
                    "DEM operation {} failed for AOI {} "
                            + "at {}. Exit code: {}.",
                    operation,
                    aoiCode,
                    result.getCompletedAt(),
                    result.getExitCode()
            );
        }

        return result;
    }

    public String getAoiFilePath(String aoiCode) {

        validateAoiCode(aoiCode);

        return configuration.getAoiDirectory()
                + "/"
                + aoiCode
                + "/aoi.geojson";
    }

    public String getDemDirectoryPath(String aoiCode) {

        validateAoiCode(aoiCode);

        return configuration.getDemDirectory()
                + "/"
                + aoiCode;
    }

    public String getDemFilePath(String aoiCode) {

        return getDemDirectoryPath(aoiCode)
                + "/dem.tif";
    }

    public String getBatchDemDirectoryPath(UUID batchId) {

        validateBatchId(batchId);

        return configuration.getDemBatchesDirectory()
                + "/"
                + batchId;
    }

    public String getBatchDemFilePath(UUID batchId) {

        return getBatchDemDirectoryPath(batchId)
                + "/dem.tif";
    }

    public String getManagementBatchDemDirectoryPath(
            UUID batchId) {

        validateBatchId(batchId);

        return configuration
                .getManagementDemBatchesDirectory()
                + "/"
                + batchId;
    }

    public String getManagementBatchDemFilePath(
            UUID batchId) {

        return getManagementBatchDemDirectoryPath(batchId)
                + "/dem.tif";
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

    private void validateBatchInputs(
            UUID batchId,
            String aoiCode,
            int marginMeters) {

        validateBatchId(batchId);

        validateAoiCode(aoiCode);

        if (marginMeters < MINIMUM_MARGIN_METERS) {

            throw new IllegalArgumentException(
                    "DEM margin must be at least "
                            + MINIMUM_MARGIN_METERS
                            + " meters."
            );
        }
    }

    private void validateBatchId(UUID batchId) {

        Objects.requireNonNull(
                batchId,
                "Batch ID is required."
        );
    }

    private void validateBatchAoiFile(
            String batchAoiFile) {

        if (batchAoiFile == null
                || batchAoiFile.isBlank()) {

            throw new IllegalArgumentException(
                    "Batch AOI file is required."
            );
        }

        java.nio.file.Path root =
                java.nio.file.Path.of(
                        configuration.getContainerDataDirectory()
                ).normalize();

        java.nio.file.Path path =
                java.nio.file.Path.of(batchAoiFile)
                        .normalize();

        if (!path.isAbsolute()
                || !path.startsWith(root)
                || path.equals(root)
                || !path.toString().equals(batchAoiFile)
                || !path.toString().endsWith(".geojson")) {

            throw new IllegalArgumentException(
                    "Invalid batch AOI file path."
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
}