package InSAR4SMCore.InSAR4SMExecution.Results;

import InSAR4SMCore.InSAR4SMExecution.Configuration
        .InSAR4SMExecutionConfiguration.SatelliteMission;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Objects;
import java.util.UUID;

public record InSAR4SMResult(

        UUID id,
        UUID jobId,
        long aoiId,
        String aoiCode,

        String executionId,
        String processingAttemptId,
        SatelliteMission satelliteMission,

        String trackId,
        LocalDate targetDate,
        LocalDate historicalStartDate,
        LocalDate historicalEndDate,
        int minimumDryAcquisitions,

        Instant acquisitionDate,
        String outputFormat,
        String relativePath,

        String coordinateReferenceSystem,
        String measurementUnit,

        long sizeBytes,
        String sha256,
        String imageId,
        String algorithmVersion,

        Instant generatedAt,
        Instant validatedAt,
        Instant registeredAt,

        SoilMoistureStatistics statistics

) {

    /** Persistent AOI-level aggregate; independent of job and temporary files. */
    public record DailyAggregate(
            long aoiId,
            String aoiCode,
            LocalDate acquisitionDate,
            double mean,
            long runCount,
            String measurementUnit
    ) {
        public DailyAggregate {
            Objects.requireNonNull(acquisitionDate, "Acquisition date is required.");
            if (aoiId <= 0 || aoiCode == null || !aoiCode.matches("AOI-\\d+-\\d+")
                    || !Double.isFinite(mean) || runCount <= 0
                    || measurementUnit == null || measurementUnit.isBlank()) {
                throw new IllegalArgumentException("Invalid daily aggregate.");
            }
        }
    }

    /** One validated logical-run contribution, used transiently before commit. */
    public record DailyContribution(
            UUID jobId,
            long aoiId,
            String aoiCode,
            LocalDate acquisitionDate,
            double mean,
            String measurementUnit
    ) {
        public DailyContribution {
            Objects.requireNonNull(jobId, "Job ID is required.");
            new DailyAggregate(aoiId, aoiCode, acquisitionDate, mean, 1, measurementUnit);
        }
    }

    public LocalDate acquisitionDayUtc() {
        return acquisitionDate.atZone(ZoneOffset.UTC).toLocalDate();
    }

    public enum SampleKind {

        GRID_POINT,

        RASTER_PIXEL,

        UNKNOWN
    }

    public record SoilMoistureStatistics(

            Double mean,
            Double minimum,
            Double maximum,
            Double median,
            Double standardDeviation,

            long totalPixelCount,
            long validPixelCount,

            Instant calculatedAt,

            SampleKind sampleKind

    ) {

        public SoilMoistureStatistics {

            Objects.requireNonNull(
                    calculatedAt,
                    "Statistics calculation timestamp is required."
            );

            Objects.requireNonNull(
                    sampleKind,
                    "Statistics sample kind is required."
            );

            if (totalPixelCount < 0
                    || validPixelCount < 0
                    || validPixelCount > totalPixelCount) {

                throw new IllegalArgumentException(
                        "Invalid sample counts."
                );
            }

            if (validPixelCount == 0) {

                if (mean != null
                        || minimum != null
                        || maximum != null
                        || median != null
                        || standardDeviation != null) {

                    throw new IllegalArgumentException(
                            "Statistics must be null when "
                                    + "no valid samples exist."
                    );
                }

            } else {

                validateFinite(mean, "Mean");

                validateFinite(minimum, "Minimum");

                validateFinite(maximum, "Maximum");

                validateFinite(median, "Median");

                validateFinite(
                        standardDeviation,
                        "Standard deviation"
                );

                if (minimum > maximum) {

                    throw new IllegalArgumentException(
                            "Minimum cannot exceed maximum."
                    );
                }

                if (!isWithinRange(mean, minimum, maximum)) {

                    throw new IllegalArgumentException(
                            "Mean is outside the result range."
                    );
                }

                if (!isWithinRange(median, minimum, maximum)) {

                    throw new IllegalArgumentException(
                            "Median is outside the result range."
                    );
                }

                if (standardDeviation < 0) {

                    throw new IllegalArgumentException(
                            "Standard deviation cannot be negative."
                    );
                }
            }
        }

        // Compatibility constructor for existing records and services.

        public SoilMoistureStatistics(

                Double mean,
                Double minimum,
                Double maximum,
                Double median,
                Double standardDeviation,

                long totalPixelCount,
                long validPixelCount,

                Instant calculatedAt

        ) {

            this(
                    mean,
                    minimum,
                    maximum,
                    median,
                    standardDeviation,
                    totalPixelCount,
                    validPixelCount,
                    calculatedAt,
                    SampleKind.UNKNOWN
            );
        }

        public long getTotalSampleCount() {

            return totalPixelCount;
        }

        public long getValidSampleCount() {

            return validPixelCount;
        }

        public long getInvalidSampleCount() {

            return totalPixelCount - validPixelCount;
        }

        public Double getValidSamplePercentage() {

            if (totalPixelCount == 0) {

                return null;
            }

            return 100.0
                    * validPixelCount
                    / totalPixelCount;
        }

        public Double getInvalidSamplePercentage() {

            if (totalPixelCount == 0) {

                return null;
            }

            return 100.0
                    * getInvalidSampleCount()
                    / totalPixelCount;
        }

        public boolean hasValidSamples() {

            return validPixelCount > 0;
        }

        public boolean isGridPointBased() {

            return sampleKind == SampleKind.GRID_POINT;
        }

        public boolean isRasterPixelBased() {

            return sampleKind == SampleKind.RASTER_PIXEL;
        }

        // Legacy methods retained for existing Java callers.
        // These counts must not be interpreted as geographic area.

        @Deprecated
        public long getInvalidPixelCount() {

            return getInvalidSampleCount();
        }

        @Deprecated
        public double getValidPixelPercentage() {

            Double percentage = getValidSamplePercentage();

            return percentage == null
                    ? 0.0
                    : percentage;
        }

        @Deprecated
        public double getInvalidPixelPercentage() {

            Double percentage = getInvalidSamplePercentage();

            return percentage == null
                    ? 0.0
                    : percentage;
        }

        @Deprecated
        public boolean hasValidPixels() {

            return hasValidSamples();
        }

        private static boolean isWithinRange(
                double value,
                double minimum,
                double maximum) {

            double scale = Math.max(
                    Math.abs(minimum),
                    Math.abs(maximum)
            );

            double tolerance = 8.0 * Math.ulp(scale);

            return value >= minimum - tolerance
                    && value <= maximum + tolerance;
        }

        private static void validateFinite(
                Double value,
                String fieldName) {

            if (value == null
                    || !Double.isFinite(value)) {

                throw new IllegalArgumentException(
                        fieldName + " must be a finite number."
                );
            }
        }
    }

    public InSAR4SMResult {

        Objects.requireNonNull(id);

        Objects.requireNonNull(jobId);

        Objects.requireNonNull(satelliteMission);

        Objects.requireNonNull(acquisitionDate);

        Objects.requireNonNull(targetDate);

        Objects.requireNonNull(historicalStartDate);

        Objects.requireNonNull(historicalEndDate);

        Objects.requireNonNull(generatedAt);

        Objects.requireNonNull(validatedAt);

        Objects.requireNonNull(registeredAt);

        if (aoiId <= 0
                || minimumDryAcquisitions < 2
                || minimumDryAcquisitions > 5
                || sizeBytes <= 0) {

            throw new IllegalArgumentException(
                    "Invalid result metadata."
            );
        }

        if (historicalStartDate.isAfter(historicalEndDate)

                || !historicalEndDate.equals(targetDate)

                || validatedAt.isBefore(generatedAt)

                || registeredAt.isBefore(validatedAt)) {

            throw new IllegalArgumentException(
                    "Invalid result chronology."
            );
        }

        LocalDate acquisitionDay =
                acquisitionDate
                        .atZone(ZoneOffset.UTC)
                        .toLocalDate();

        if (acquisitionDay.isBefore(historicalStartDate)
                || acquisitionDay.isAfter(historicalEndDate)) {

            throw new IllegalArgumentException(
                    "Acquisition date is outside "
                            + "the historical processing period."
            );
        }

        for (String value : new String[]{

                aoiCode,
                executionId,
                processingAttemptId,
                trackId,
                outputFormat,
                relativePath,
                imageId,
                sha256

        }) {

            if (value == null || value.isBlank()) {

                throw new IllegalArgumentException(
                        "Required result metadata is missing."
                );
            }
        }

        if (!aoiCode.matches("AOI-\\d+-\\d+")) {

            throw new IllegalArgumentException(
                    "Invalid AOI code."
            );
        }

        if (!sha256.matches("[0-9a-f]{64}")) {

            throw new IllegalArgumentException(
                    "Invalid SHA-256."
            );
        }

        if (relativePath.startsWith("/")
                || relativePath.contains("\\")
                || relativePath.contains(":")) {

            throw new IllegalArgumentException(
                    "Result path must be relative to shared storage."
            );
        }

        for (String component : relativePath.split("/", -1)) {

            if (component.isBlank()
                    || component.equals(".")
                    || component.equals("..")) {

                throw new IllegalArgumentException(
                        "Invalid result path component."
                );
            }
        }

        if (statistics != null) {

            if (measurementUnit == null
                    || measurementUnit.isBlank()) {

                throw new IllegalArgumentException(
                        "Statistics measurement unit is required."
                );
            }

            if (statistics.calculatedAt()
                    .isAfter(registeredAt)) {

                throw new IllegalArgumentException(
                        "Statistics calculation cannot "
                                + "follow result registration."
                );
            }
        }
    }

    // Compatibility constructor for existing services.

    public InSAR4SMResult(

            UUID id,
            UUID jobId,
            long aoiId,
            String aoiCode,

            String executionId,
            String processingAttemptId,
            SatelliteMission satelliteMission,

            String trackId,
            LocalDate targetDate,
            LocalDate historicalStartDate,
            LocalDate historicalEndDate,
            int minimumDryAcquisitions,

            Instant acquisitionDate,
            String outputFormat,
            String relativePath,

            String coordinateReferenceSystem,
            String measurementUnit,

            long sizeBytes,
            String sha256,
            String imageId,
            String algorithmVersion,

            Instant generatedAt,
            Instant validatedAt,
            Instant registeredAt

    ) {

        this(

                id,
                jobId,
                aoiId,
                aoiCode,

                executionId,
                processingAttemptId,
                satelliteMission,

                trackId,
                targetDate,
                historicalStartDate,
                historicalEndDate,
                minimumDryAcquisitions,

                acquisitionDate,
                outputFormat,
                relativePath,

                coordinateReferenceSystem,
                measurementUnit,

                sizeBytes,
                sha256,
                imageId,
                algorithmVersion,

                generatedAt,
                validatedAt,
                registeredAt,

                null
        );
    }

    public boolean hasStatistics() {

        return statistics != null;
    }

    public boolean hasValidSoilMoistureValues() {

        return statistics != null
                && statistics.hasValidSamples();
    }

    public SampleKind getSampleKind() {

        return statistics == null
                ? SampleKind.UNKNOWN
                : statistics.sampleKind();
    }

    public Long getTotalSampleCount() {

        return statistics == null
                ? null
                : statistics.getTotalSampleCount();
    }

    public Long getValidSampleCount() {

        return statistics == null
                ? null
                : statistics.getValidSampleCount();
    }

    public Double getValidSamplePercentage() {

        return statistics == null
                ? null
                : statistics.getValidSamplePercentage();
    }
}