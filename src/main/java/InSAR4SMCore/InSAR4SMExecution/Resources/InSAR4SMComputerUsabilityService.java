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
    // Approximate requirements for one additional activity at a time.
    private static final List<Activity> ACTIVITIES = List.of(
            new Activity("Everyday tasks", 1, 512),
            new Activity("Video streaming", 1.5, 1024),
            new Activity("Coding & Development", 3, 2048),
            new Activity("Gaming & Heavy workloads", 8, 4096));

    public enum Status { AVAILABLE, LIMITED, NOT_RECOMMENDED, UNKNOWN }
    // Keep capacityPercent for existing dashboard clients. New clients can display status alone.
    public record Indicator(String activity, Integer capacityPercent, Status status) {}

    public List<Indicator> estimate(InSAR4SMResourceManager.Assessment assessment, int workers) {
        if (assessment == null || assessment.snapshot() == null || assessment.snapshot().host() == null
                || assessment.recommendation() == null || !assessment.recommendation().allows(workers)) {
            return ACTIVITIES.stream().map(a -> new Indicator(a.name(), null, Status.UNKNOWN)).toList();
        }
        // Admission already enforces both host and Docker limits. Desktop apps use host
        // resources. Existing apps are included in the live measurements, and the unused
        // share from the utilization policy is part of the remaining desktop capacity.
        var host = assessment.snapshot().host();
        double cpu = Math.max(0, host.logicalCpuCount() * (1 - host.cpuUsagePercent() / 100)
                - workers - configuration.getAcquisitionCpuReserve());
        double memory = Math.max(0, (double) host.availableMemoryBytes()
                - configuration.getAcquisitionMemoryReserveBytes()
                - (double) workers * configuration.getWorkerMemoryBudgetBytes());
        return ACTIVITIES.stream().map(a -> {
            double ratio = Math.min(cpu / a.cpuCores(), memory / (a.memoryMiB() * MIB));
            int percent = (int) Math.floor(100 * Math.min(1, ratio));
            Status status = percent == 100 ? Status.AVAILABLE : percent >= 40 ? Status.LIMITED : Status.NOT_RECOMMENDED;
            return new Indicator(a.name(), percent, status);
        }).toList();
    }
}
