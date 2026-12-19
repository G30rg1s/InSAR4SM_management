package InSAR4SMCore.InSAR4SMExecution.Configuration;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.UUID;

public class InSAR4SMExecutionRequest {

    public enum ExecutionScope {
        SELECTED_AOIS,
        TOTAL_EUROPE
    }

    private UUID authenticationSessionId;

    private ExecutionScope executionScope =
            ExecutionScope.SELECTED_AOIS;

    private List<Long> aoiIds = new ArrayList<>();

    private InSAR4SMExecutionConfiguration configuration =
            new InSAR4SMExecutionConfiguration();

    public InSAR4SMExecutionRequest() {
    }

    public InSAR4SMExecutionRequest(
            UUID authenticationSessionId,
            ExecutionScope executionScope,
            List<Long> aoiIds,
            InSAR4SMExecutionConfiguration configuration) {

        setAuthenticationSessionId(authenticationSessionId);
        setExecutionScope(executionScope);
        setAoiIds(aoiIds);
        setConfiguration(configuration);
    }

    public UUID getAuthenticationSessionId() {
        return authenticationSessionId;
    }

    public void setAuthenticationSessionId(
            UUID authenticationSessionId) {

        this.authenticationSessionId = authenticationSessionId;
    }

    public ExecutionScope getExecutionScope() {
        return executionScope;
    }

    public void setExecutionScope(
            ExecutionScope executionScope) {

        if (executionScope == null) {

            throw new IllegalArgumentException(
                    "Execution scope is required."
            );
        }

        this.executionScope = executionScope;
    }

    public List<Long> getAoiIds() {
        return List.copyOf(aoiIds);
    }

    public void setAoiIds(List<Long> aoiIds) {

        if (aoiIds == null) {

            this.aoiIds = new ArrayList<>();

            return;
        }

        for (Long aoiId : aoiIds) {

            if (aoiId == null || aoiId <= 0) {

                throw new IllegalArgumentException(
                        "All AOI IDs must be positive numbers."
                );
            }
        }

        this.aoiIds = new ArrayList<>(
                new LinkedHashSet<>(aoiIds)
        );
    }

    public InSAR4SMExecutionConfiguration getConfiguration() {

        return configuration == null
                ? null
                : configuration.copy();
    }

    public void setConfiguration(
            InSAR4SMExecutionConfiguration configuration) {

        if (configuration == null) {

            throw new IllegalArgumentException(
                    "Execution configuration is required."
            );
        }

        this.configuration = configuration.copy();
    }

    public boolean isTotalEurope() {

        return executionScope == ExecutionScope.TOTAL_EUROPE;
    }

    public boolean isSelectedAois() {

        return executionScope == ExecutionScope.SELECTED_AOIS;
    }

    public boolean hasSelectedAois() {

        return !aoiIds.isEmpty();
    }

    public int getSelectedAoiCount() {

        return aoiIds.size();
    }

    public List<String> validateRequest() {

        List<String> errors = new ArrayList<>();

        if (authenticationSessionId == null) {

            errors.add(
                    "Authentication session ID is required."
            );
        }

        if (executionScope == null) {

            errors.add(
                    "Execution scope is required."
            );
        }

        if (isSelectedAois() && !hasSelectedAois()) {

            errors.add(
                    "At least one AOI must be selected."
            );
        }

        if (isTotalEurope() && hasSelectedAois()) {

            errors.add(
                    "Individual AOI IDs must not be provided "
                            + "in Total Europe mode."
            );
        }

        if (configuration == null) {

            errors.add(
                    "Execution configuration is required."
            );
        } else {
            String name = configuration.getJobName();
            if (name == null || name.codePoints().noneMatch(c ->
                    !Character.isWhitespace(c) && !Character.isSpaceChar(c)
                    && !Character.isISOControl(c) && Character.getType(c) != Character.FORMAT)) {
                errors.add("Job name is required.");
            } else if (name.codePoints().anyMatch(Character::isISOControl)) {
                errors.add("Job name cannot contain control characters.");
            }
        }

        return List.copyOf(errors);
    }

    public void validateOrThrow() {

        List<String> errors = validateRequest();

        if (!errors.isEmpty()) {

            throw new IllegalArgumentException(
                    String.join(" ", errors)
            );
        }
    }

    public InSAR4SMExecutionRequest copy() {

        return new InSAR4SMExecutionRequest(
                authenticationSessionId,
                executionScope,
                aoiIds,
                configuration
        );
    }
}