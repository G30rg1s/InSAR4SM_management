package InSAR4SMCore.InSAR4SMExecution.Resources;

import java.util.List;
import org.springframework.stereotype.Service;

/** Indicative host CPU/RAM headroom, not a performance guarantee. */
@Service
public class InSAR4SMComputerUsabilityService {
    private final InSAR4SMResourceConfiguration configuration;
    private static final long MIB = 1024L * 1024;

    public InSAR4SMComputerUsabilityService(InSAR4SMResourceConfiguration configuration) {
        this.configuration = configuration;
    }

    private record Activity(String name, double cpuCores, long memoryMiB) {}
    private static final List<Activity> ACTIVITIES = List.of(
            new Activity("Chrome", 1, 1024), new Activity("Word", .8, 512),
            new Activity("YouTube", 1.5, 1024), new Activity("Netflix", 1.5, 1024),
            new Activity("Coding / IntelliJ", 3, 2048), new Activity("Video calls", 2, 1024),
            new Activity("Maven Build", 5, 2048), new Activity("Docker Build", 6, 3072),
            new Activity("QGIS", 5, 3072), new Activity("Photo / Video Editing", 6, 4096),
            new Activity("Gaming", 8, 4096));

    public enum Status { AVAILABLE, LIMITED, NOT_RECOMMENDED, UNKNOWN }
    public record Indicator(String activity, Integer capacityPercent, Status status) {}

    public List<Indicator> estimate(InSAR4SMResourceManager.Assessment assessment, int workers) {
        if (assessment == null || assessment.snapshot() == null || assessment.snapshot().host() == null
                || assessment.recommendation() == null || !assessment.recommendation().allows(workers)) {
            return ACTIVITIES.stream().map(a -> new Indicator(a.name(), null, Status.UNKNOWN)).toList();
        }
        var host = assessment.snapshot().host();
        double cpu = Math.max(0, host.logicalCpuCount() * (1 - host.cpuUsagePercent() / 100)
                - workers - configuration.getAcquisitionCpuReserve());
        double memory = Math.max(0, (double) host.availableMemoryBytes()
                - configuration.getHostMemoryReserveBytes() - configuration.getAcquisitionMemoryReserveBytes()
                - (double) workers * configuration.getWorkerMemoryBudgetBytes());
        return ACTIVITIES.stream().map(a -> {
            double ratio = Math.min(cpu / a.cpuCores(), memory / (a.memoryMiB() * MIB));
            int percent = (int) Math.floor(100 * Math.min(1, ratio));
            Status status = percent == 100 ? Status.AVAILABLE : percent >= 40 ? Status.LIMITED : Status.NOT_RECOMMENDED;
            return new Indicator(a.name(), percent, status);
        }).toList();
    }
}
