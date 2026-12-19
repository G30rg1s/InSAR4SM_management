package InSAR4SMCore.InSAR4SMExecution.Configuration;

import java.time.LocalDate;
import java.time.ZoneId;

public class InSAR4SMExecutionConfiguration {

    public static final int MIN_DRY_ACQUISITIONS = 2;

    public static final int MAX_MINIMUM_DRY_ACQUISITIONS = 5;

    public static final int DEFAULT_MINIMUM_DRY_ACQUISITIONS = 2;

    private static final ZoneId EXECUTION_TIME_ZONE =
            ZoneId.of("Europe/Athens");

    public enum TargetDateMode {
        CURRENT_DATE,
        FIXED_DATE
    }

    public enum SatelliteMission {
        NISAR
    }

    private TargetDateMode targetDateMode =
            TargetDateMode.CURRENT_DATE;

    private SatelliteMission satelliteMission =
            SatelliteMission.NISAR;

    private LocalDate targetDate;

    private int minimumDryAcquisitions =
            DEFAULT_MINIMUM_DRY_ACQUISITIONS;

    private int parallelWorkers = 1;
    private String jobName;

    public String getJobName() {
        return jobName;
    }

    public void setJobName(String jobName) {
        this.jobName = jobName == null ? null : jobName.strip();
    }

    public InSAR4SMExecutionConfiguration() {
    }

    public InSAR4SMExecutionConfiguration(
            TargetDateMode targetDateMode,
            LocalDate targetDate,
            int minimumDryAcquisitions) {

        this(
                targetDateMode,
                targetDate,
                minimumDryAcquisitions,
                SatelliteMission.NISAR
        );
    }

    public InSAR4SMExecutionConfiguration(
            TargetDateMode targetDateMode,
            LocalDate targetDate,
            int minimumDryAcquisitions,
            SatelliteMission satelliteMission) {

        setTargetDateMode(targetDateMode);
        setTargetDate(targetDate);
        setMinimumDryAcquisitions(minimumDryAcquisitions);
        setSatelliteMission(satelliteMission);
    }

    public TargetDateMode getTargetDateMode() {
        return targetDateMode;
    }

    public void setTargetDateMode(
            TargetDateMode targetDateMode) {

        if (targetDateMode == null) {
            throw new IllegalArgumentException(
                    "Target date mode is required."
            );
        }

        this.targetDateMode = targetDateMode;
    }

    public SatelliteMission getSatelliteMission() {
        return satelliteMission;
    }

    public void setSatelliteMission(
            SatelliteMission satelliteMission) {

        if (satelliteMission != SatelliteMission.NISAR) {

            throw new IllegalArgumentException(
                    "Only NISAR is supported."
            );
        }

        this.satelliteMission = satelliteMission;
    }

    public LocalDate getTargetDate() {
        return targetDate;
    }

    public void setTargetDate(LocalDate targetDate) {
        this.targetDate = targetDate;
    }

    public int getMinimumDryAcquisitions() {
        return minimumDryAcquisitions;
    }

    public void setMinimumDryAcquisitions(
            int minimumDryAcquisitions) {

        if (minimumDryAcquisitions < MIN_DRY_ACQUISITIONS
                || minimumDryAcquisitions
                > MAX_MINIMUM_DRY_ACQUISITIONS) {

            throw new IllegalArgumentException(
                    "Minimum dry acquisitions must be between 2 and 5."
            );
        }

        this.minimumDryAcquisitions = minimumDryAcquisitions;
    }

    public int getParallelWorkers() {
        return parallelWorkers;
    }

    public void setParallelWorkers(int parallelWorkers) {
        if (parallelWorkers < 1) {
            throw new IllegalArgumentException("Parallel workers must be at least 1.");
        }
        this.parallelWorkers = parallelWorkers;
    }

    public boolean isAutomaticHistoricalExtension() {
        return true;
    }

    public boolean isRetainAllEligibleDryAcquisitions() {
        return true;
    }

    public boolean isReuseDownloadedDatasets() {
        return true;
    }

    public boolean isAutomaticReauthentication() {
        return true;
    }

    public LocalDate resolveTargetDate() {

        if (targetDateMode == TargetDateMode.CURRENT_DATE) {

            return LocalDate.now(EXECUTION_TIME_ZONE);
        }

        if (targetDate == null) {

            throw new IllegalStateException(
                    "A fixed target date must be provided."
            );
        }

        return targetDate;
    }

    public InSAR4SMExecutionConfiguration copy() {

        InSAR4SMExecutionConfiguration copy = new InSAR4SMExecutionConfiguration(
                targetDateMode,
                targetDate,
                minimumDryAcquisitions,
                satelliteMission
        );
        copy.setParallelWorkers(parallelWorkers);
        copy.setJobName(jobName);
        return copy;
    }
}