package InSAR4SMCore.InSAR4SMExecution.Configuration;

import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;

@Component
public class InSAR4SMExecutionConfigurationValidator {

    private static final ZoneId EXECUTION_TIME_ZONE =
            ZoneId.of("Europe/Athens");

    public List<String> validate(
            InSAR4SMExecutionConfiguration configuration) {

        List<String> errors = new ArrayList<>();

        if (configuration == null) {

            errors.add("Execution configuration is required.");

            return List.copyOf(errors);
        }

        validateTargetDate(configuration, errors);

        validateMinimumDryAcquisitions(configuration, errors);
        validateMinimumNisarCoveragePercent(configuration, errors);

        validateSatelliteMission(configuration, errors);

        if (configuration.getParallelWorkers() < 1) {
            errors.add("Parallel workers must be at least 1.");
        }

        return List.copyOf(errors);
    }

    private void validateTargetDate(
            InSAR4SMExecutionConfiguration configuration,
            List<String> errors) {

        InSAR4SMExecutionConfiguration.TargetDateMode mode =
                configuration.getTargetDateMode();

        if (mode == null) {

            errors.add("Target date mode is required.");

            return;
        }

        if (mode == InSAR4SMExecutionConfiguration
                .TargetDateMode.FIXED_DATE) {

            LocalDate targetDate = configuration.getTargetDate();

            if (targetDate == null) {

                errors.add(
                        "A target date must be provided in fixed date mode."
                );

                return;
            }

            LocalDate currentDate =
                    LocalDate.now(EXECUTION_TIME_ZONE);

            if (targetDate.isAfter(currentDate)) {

                errors.add(
                        "Target date cannot be in the future."
                );
            }
        }
    }

    private void validateMinimumDryAcquisitions(
            InSAR4SMExecutionConfiguration configuration,
            List<String> errors) {

        int minimumDryAcquisitions =
                configuration.getMinimumDryAcquisitions();

        if (minimumDryAcquisitions
                < InSAR4SMExecutionConfiguration.MIN_DRY_ACQUISITIONS

                || minimumDryAcquisitions
                > InSAR4SMExecutionConfiguration
                .MAX_MINIMUM_DRY_ACQUISITIONS) {

            errors.add(
                    "Minimum dry acquisitions must be between 2 and 5."
            );
        }
    }

    private void validateMinimumNisarCoveragePercent(
            InSAR4SMExecutionConfiguration configuration,
            List<String> errors) {

        if (!InSAR4SMExecutionConfiguration.isValidMinimumNisarCoveragePercent(
                configuration.getMinimumNisarCoveragePercent())) {
            errors.add("Minimum NISAR AOI coverage must be a number in (0, 100].");
        }
    }

    private void validateSatelliteMission(
            InSAR4SMExecutionConfiguration configuration,
            List<String> errors) {

        InSAR4SMExecutionConfiguration.SatelliteMission mission =
                configuration.getSatelliteMission();

        if (mission != InSAR4SMExecutionConfiguration
                .SatelliteMission.NISAR) {

            errors.add("Only NISAR is supported.");
        }
    }

    /**
     * Validate a new execution against the freshly measured total worker limit.
     * Acquisition and processing share this budget; one worker is valid for
     * serial execution without overlapping acquisition and processing.
     */
    public List<String> validateForStart(
            InSAR4SMExecutionConfiguration configuration,
            int maximumWorkers) {

        List<String> errors = new ArrayList<>(validate(configuration));

        if (maximumWorkers <= 0) {
            errors.add("Insufficient resources to start execution.");
        } else if (configuration != null
                && configuration.getParallelWorkers() > maximumWorkers) {
            errors.add("Selected parallel workers exceed the available maximum.");
        }

        return List.copyOf(errors);
    }

    public boolean isValid(
            InSAR4SMExecutionConfiguration configuration) {

        return validate(configuration).isEmpty();
    }

    public void validateOrThrow(
            InSAR4SMExecutionConfiguration configuration) {

        List<String> errors = validate(configuration);

        if (!errors.isEmpty()) {

            throw new IllegalArgumentException(
                    String.join(" ", errors)
            );
        }
    }
}