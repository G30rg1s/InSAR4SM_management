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
import java.util.UUID;
import java.util.function.Consumer;

@Service
public class DEMExecutionService {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(DEMExecutionService.class);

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
                message -> {
                }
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

        Instant requestedAt = Instant.now();

        LOGGER.info(
                "DEM acquisition requested for AOI {} "
                        + "at {}. Execution ID: {}",
                aoiCode,
                requestedAt,
                executionId
        );

        List<String> arguments = List.of(
                "dem",
                "--aoi",
                aoiCode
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
                    "DEM acquisition completed for AOI {} "
                            + "at {}. Duration: {} ms.",
                    aoiCode,
                    result.getCompletedAt(),
                    result.getExecutionDurationMs()
            );

        } else if (result.isCancelled()) {

            LOGGER.info(
                    "DEM acquisition cancelled for AOI {} "
                            + "at {}.",
                    aoiCode,
                    result.getCompletedAt()
            );

        } else {

            LOGGER.warn(
                    "DEM acquisition failed for AOI {} "
                            + "at {}. Exit code: {}.",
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

    private void validateAoiCode(String aoiCode) {

        if (aoiCode == null
                || !aoiCode.matches("AOI-\\d+-\\d+")) {

            throw new IllegalArgumentException(
                    "Invalid AOI code."
            );
        }
    }
}