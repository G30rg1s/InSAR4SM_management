package InSAR4SMCore.InSAR4SMExecution.Resources;

import java.time.Instant;
import java.time.Duration;
import org.springframework.stereotype.Service;

@Service
public class InSAR4SMWorkerRecommendationService {
    private final InSAR4SMResourceConfiguration configuration;

    public InSAR4SMWorkerRecommendationService(InSAR4SMResourceConfiguration configuration) {
        this.configuration = configuration;
    }

    public record Recommendation(int maximumWorkers, int recommendedWorkers, String reason) {
        public boolean allows(int workers) { return workers >= 1 && workers <= maximumWorkers; }
    }

    public Recommendation recommend(InSAR4SMResourceSnapshot snapshot) {
        Instant now = Instant.now();
        if (snapshot == null || snapshot.host() == null || snapshot.docker() == null
                || snapshot.storage() == null) {
            return new Recommendation(0, 0, "Resource measurements unavailable.");
        }
        var host = snapshot.host();
        var docker = snapshot.docker();
        if (!fresh(snapshot.capturedAt(), now) || !fresh(host.measuredAt(), now)
                || !fresh(docker.measuredAt(), now) || !fresh(snapshot.storage().measuredAt(), now)) {
            return new Recommendation(0, 0, "Resource measurements expired.");
        }
        double cpu = Math.min(host.logicalCpuCount() * (1 - host.cpuUsagePercent() / 100),
                docker.logicalCpuCount() * (1 - docker.cpuUsagePercent() / 100));
        int cpuLimit = (int) Math.max(0, Math.floor(cpu - configuration.getAcquisitionCpuReserve()));
        long hostMemory = subtract(subtract(host.availableMemoryBytes(), configuration.getHostMemoryReserveBytes()),
                configuration.getAcquisitionMemoryReserveBytes());
        long dockerMemory = subtract(subtract(docker.availableMemoryBytes(), configuration.getDockerMemoryReserveBytes()),
                configuration.getAcquisitionMemoryReserveBytes());
        long memoryLimit = Math.min(hostMemory, dockerMemory) / configuration.getWorkerMemoryBudgetBytes();
        int max = (int) Math.min(cpuLimit, memoryLimit);
        if (snapshot.storage().availableBytes() == 0) max = 0;
        return new Recommendation(max, max == 0 ? 0 : Math.max(1, max - configuration.getRecommendedWorkerMargin()),
                max == 0 ? "Insufficient available resources." : "Estimated CPU and memory capacity; storage admission required.");
    }

    private boolean fresh(Instant measuredAt, Instant now) {
        return !measuredAt.isAfter(now) && Duration.between(measuredAt, now)
                .compareTo(Duration.ofSeconds(configuration.getSnapshotMaxAgeSeconds())) <= 0;
    }

    private static long subtract(long available, long reserve) {
        return available <= reserve ? 0 : available - reserve;
    }
}
