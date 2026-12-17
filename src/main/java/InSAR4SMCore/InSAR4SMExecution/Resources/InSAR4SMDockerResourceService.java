package InSAR4SMCore.InSAR4SMExecution.Resources;

import com.github.dockerjava.api.DockerClient;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Optional;

/** Read-only Docker engine capacity and Linux VM resource measurements. */
@Service
public class InSAR4SMDockerResourceService {
    private final DockerClient dockerClient;

    public InSAR4SMDockerResourceService(
            @Qualifier("inSAR4SMImagePullClient") DockerClient dockerClient) {
        this.dockerClient = dockerClient;
    }

    /** Unavailable or inconsistent measurements must not be interpreted as free resources. */
    public Optional<InSAR4SMResourceSnapshot.DockerResources> readSnapshot() {
        try {
            var info = dockerClient.infoCmd().exec();
            Integer cpus = info.getNCPU();
            Long total = info.getMemTotal();
            if (cpus == null || cpus < 1 || total == null || total <= 0) {
                return Optional.empty();
            }
            CpuSample first = readCpu();
            Thread.sleep(500);
            CpuSample second = readCpu();
            if (first.count() != cpus || second.count() != cpus) {
                return Optional.empty();
            }
            long elapsed = second.total() - first.total();
            long idle = second.idle() - first.idle();
            if (elapsed <= 0 || idle < 0 || idle > elapsed) {
                return Optional.empty();
            }
            long vmTotal = -1;
            long vmAvailable = -1;
            for (String line : Files.readAllLines(Path.of("/proc/meminfo"))) {
                if (line.startsWith("MemTotal:")) vmTotal = memoryBytes(line);
                if (line.startsWith("MemAvailable:")) vmAvailable = memoryBytes(line);
            }
            // Reject measurements from a different kernel or a virtualized proc view.
            if (vmTotal <= 0 || vmAvailable < 0 || vmAvailable > vmTotal
                    || Math.abs((double) vmTotal - total) > total * 0.05) {
                return Optional.empty();
            }
            long available = Math.max(0, Math.min(total, vmAvailable - Math.max(0, vmTotal - total)));
            double usage = 100.0 * (elapsed - idle) / elapsed;
            return Optional.of(new InSAR4SMResourceSnapshot.DockerResources(
                    Instant.now(), cpus, usage, total, available));
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return Optional.empty();
        } catch (IOException | RuntimeException exception) {
            return Optional.empty();
        }
    }

    private static long memoryBytes(String line) {
        String[] fields = line.trim().split("\\s+");
        if (fields.length != 3 || !"kB".equals(fields[2])) {
            throw new IllegalArgumentException("Invalid memory measurement");
        }
        return Math.multiplyExact(Long.parseLong(fields[1]), 1024L);
    }

    private static CpuSample readCpu() throws IOException {
        var lines = Files.readAllLines(Path.of("/proc/stat"));
        String[] fields = lines.get(0).trim().split("\\s+");
        if (fields.length < 9 || !"cpu".equals(fields[0])) {
            throw new IOException("Invalid CPU measurement");
        }
        long total = 0;
        // Guest counters are already included in user/nice counters.
        for (int i = 1; i <= 8; i++) total = Math.addExact(total, Long.parseLong(fields[i]));
        long idle = Math.addExact(Long.parseLong(fields[4]), Long.parseLong(fields[5]));
        int count = (int) lines.stream().filter(line -> line.matches("cpu[0-9]+\\s+.*")).count();
        return new CpuSample(total, idle, count);
    }

    private record CpuSample(long total, long idle, int count) { }
}
