package InSAR4SMCore.InSAR4SMExecution.Resources;

import java.math.BigDecimal;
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
        if (snapshot.storage().availableBytes() == 0) {
            return new Recommendation(0, 0, "No free disk space.");
        }

        Capacity recommended = capacity(host, docker, configuration.getRecommendedUtilization());
        Capacity maximum = capacity(host, docker, configuration.getMaximumUtilization());
        int limit = maximum.workers();
        String resource = maximum.limitingResource();
        String reason;
        if (limit == 0) {
            reason = "Not enough " + resource + " for one worker.";
        } else if (recommended.workers() == 0) {
            reason = "Even one worker exceeds the recommended load. Limit set by " + resource + ".";
        } else {
            reason = "Limit set by " + resource + ".";
        }
        return new Recommendation(limit, recommended.workers(), reason);
    }

    private record Capacity(int cpu, int hostRam, int dockerRam) {
        int workers() {
            return Math.min(cpu, Math.min(hostRam, dockerRam));
        }

        String limitingResource() {
            int limit = workers();
            if (hostRam == limit && dockerRam == limit) return "host and Docker RAM";
            if (hostRam == limit) return "host RAM";
            if (dockerRam == limit) return "Docker RAM";
            return "CPU capacity";
        }
    }

    private Capacity capacity(InSAR4SMResourceSnapshot.HostResources host,
                              InSAR4SMResourceSnapshot.DockerResources docker,
                              double utilization) {
        BigDecimal share = BigDecimal.valueOf(utilization);
        BigDecimal freeCpu = availableCpu(host.logicalCpuCount(), host.cpuUsagePercent())
                .min(availableCpu(docker.logicalCpuCount(), docker.cpuUsagePercent()));
        // One logical CPU quota per worker. Include acquisition within the utilization cap.
        int cpu = freeCpu.multiply(share)
                .subtract(BigDecimal.valueOf(configuration.getAcquisitionCpuReserve()))
                .max(BigDecimal.ZERO).intValue();
        // These views share physical memory. Each must fit the same workload independently.
        return new Capacity(cpu, memoryWorkers(host.availableMemoryBytes(), share),
                memoryWorkers(docker.availableMemoryBytes(), share));
    }

    private static BigDecimal availableCpu(int logicalCpus, double usagePercent) {
        return BigDecimal.valueOf(logicalCpus)
                .multiply(BigDecimal.ONE.subtract(BigDecimal.valueOf(usagePercent).movePointLeft(2)));
    }

    private int memoryWorkers(long availableBytes, BigDecimal share) {
        // The unused share replaces the fixed host/Docker headroom for worker admission.
        // Round down to whole bytes before allocating whole workers.
        long budget = BigDecimal.valueOf(availableBytes).multiply(share).longValue();
        long remaining = Math.max(0L, budget - configuration.getAcquisitionMemoryReserveBytes());
        return (int) Math.min(Integer.MAX_VALUE, remaining / configuration.getWorkerMemoryBudgetBytes());
    }

    private boolean fresh(Instant measuredAt, Instant now) {
        return !measuredAt.isAfter(now) && Duration.between(measuredAt, now)
                .compareTo(Duration.ofSeconds(configuration.getSnapshotMaxAgeSeconds())) <= 0;
    }
}
