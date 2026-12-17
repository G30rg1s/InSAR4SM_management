package InSAR4SMCore.InSAR4SMExecution.Resources;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/** Immutable resource measurements. Null host or Docker data means unavailable, not zero usage. */
public record InSAR4SMResourceSnapshot(
        Instant capturedAt,
        HostResources host,
        DockerResources docker,
        StorageResources storage) {

    public InSAR4SMResourceSnapshot {
        Objects.requireNonNull(capturedAt, "capturedAt");
    }

    public record HostResources(Instant measuredAt, int logicalCpuCount,
                                double cpuUsagePercent, long totalMemoryBytes,
                                long availableMemoryBytes,
                                List<RunningApplication> applications) {
        public HostResources {
            Objects.requireNonNull(measuredAt, "measuredAt");
            validateCpu(logicalCpuCount, cpuUsagePercent);
            validateCapacity(totalMemoryBytes, availableMemoryBytes);
            applications = List.copyOf(applications);
        }
    }

    public record DockerResources(Instant measuredAt, int logicalCpuCount,
                                  double cpuUsagePercent, long totalMemoryBytes,
                                  long availableMemoryBytes) {
        public DockerResources {
            Objects.requireNonNull(measuredAt, "measuredAt");
            validateCpu(logicalCpuCount, cpuUsagePercent);
            validateCapacity(totalMemoryBytes, availableMemoryBytes);
        }
    }

    public record StorageResources(Instant measuredAt, long totalBytes,
                                   long availableBytes) {
        public StorageResources {
            Objects.requireNonNull(measuredAt, "measuredAt");
            validateCapacity(totalBytes, availableBytes);
        }
    }

    /** CPU percentage is normalized to the whole host, from 0 to 100. */
    public record RunningApplication(String name, double cpuUsagePercent,
                                     long memoryBytes) {
        public RunningApplication {
            if (name == null || name.isBlank() || memoryBytes < 0) {
                throw new IllegalArgumentException("Invalid application measurement.");
            }
            validateCpu(1, cpuUsagePercent);
        }
    }

    private static void validateCpu(int count, double percent) {
        if (count < 1 || !Double.isFinite(percent) || percent < 0 || percent > 100) {
            throw new IllegalArgumentException("Invalid CPU measurement.");
        }
    }

    private static void validateCapacity(long total, long available) {
        if (total <= 0 || available < 0 || available > total) {
            throw new IllegalArgumentException("Invalid resource capacity.");
        }
    }
}
