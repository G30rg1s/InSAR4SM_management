package InSAR4SMCore.InSAR4SMExecution.Resources;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;

@Configuration
public class InSAR4SMResourceConfiguration {

    public static final int RECOMMENDED_WORKER_MARGIN = 2;

    private final long workerMemoryBudgetBytes;
    private final long acquisitionMemoryReserveBytes;
    private final long dockerMemoryReserveBytes;
    private final long hostMemoryReserveBytes;
    private final double acquisitionCpuReserve;
    private final long snapshotMaxAgeSeconds;

    public InSAR4SMResourceConfiguration(
            @Value("${insar4sm.resources.worker-memory-budget-bytes:536870912}") long workerMemoryBudgetBytes,
            @Value("${insar4sm.resources.acquisition-memory-reserve-bytes:1073741824}") long acquisitionMemoryReserveBytes,
            @Value("${insar4sm.resources.docker-memory-reserve-bytes:536870912}") long dockerMemoryReserveBytes,
            @Value("${insar4sm.resources.host-memory-reserve-bytes:2147483648}") long hostMemoryReserveBytes,
            @Value("${insar4sm.resources.acquisition-cpu-reserve:1.0}") double acquisitionCpuReserve,
            @Value("${insar4sm.resources.snapshot-max-age-seconds:15}") long snapshotMaxAgeSeconds) {
        if (workerMemoryBudgetBytes <= 0 || acquisitionMemoryReserveBytes <= 0
                || dockerMemoryReserveBytes <= 0 || hostMemoryReserveBytes <= 0
                || !Double.isFinite(acquisitionCpuReserve) || acquisitionCpuReserve <= 0
                || snapshotMaxAgeSeconds <= 0) {
            throw new IllegalArgumentException("Resource budgets and snapshot age must be positive.");
        }
        this.workerMemoryBudgetBytes = workerMemoryBudgetBytes;
        this.acquisitionMemoryReserveBytes = acquisitionMemoryReserveBytes;
        this.dockerMemoryReserveBytes = dockerMemoryReserveBytes;
        this.hostMemoryReserveBytes = hostMemoryReserveBytes;
        this.acquisitionCpuReserve = acquisitionCpuReserve;
        this.snapshotMaxAgeSeconds = snapshotMaxAgeSeconds;
    }

    public long getWorkerMemoryBudgetBytes() { return workerMemoryBudgetBytes; }
    public long getAcquisitionMemoryReserveBytes() { return acquisitionMemoryReserveBytes; }
    public long getDockerMemoryReserveBytes() { return dockerMemoryReserveBytes; }
    public long getHostMemoryReserveBytes() { return hostMemoryReserveBytes; }
    public double getAcquisitionCpuReserve() { return acquisitionCpuReserve; }
    public long getSnapshotMaxAgeSeconds() { return snapshotMaxAgeSeconds; }
    public int getRecommendedWorkerMargin() { return RECOMMENDED_WORKER_MARGIN; }
}
