package InSAR4SMCore.InSAR4SMExecution.Resources;

import InSAR4SMCore.InSAR4SMStorage.InSAR4SMStorageService;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.Instant;

/** Collects fresh resource measurements and validates admission before execution. */
@Service
public class InSAR4SMResourceManager {
    private final InSAR4SMHostResourceService host;
    private final InSAR4SMDockerResourceService docker;
    private final InSAR4SMStorageService storage;
    private final InSAR4SMWorkerRecommendationService recommendations;

    public InSAR4SMResourceManager(InSAR4SMHostResourceService host,
            InSAR4SMDockerResourceService docker, InSAR4SMStorageService storage,
            InSAR4SMWorkerRecommendationService recommendations) {
        this.host = host;
        this.docker = docker;
        this.storage = storage;
        this.recommendations = recommendations;
    }

    public record Assessment(InSAR4SMResourceSnapshot snapshot,
            InSAR4SMWorkerRecommendationService.Recommendation recommendation) { }

    public record Admission(boolean allowed, Assessment assessment, String reason) { }

    public Assessment refresh() {
        var dockerSnapshot = docker.readSnapshot().orElse(null);
        var hostSnapshot = host.readSnapshot().orElse(null);
        InSAR4SMResourceSnapshot.StorageResources disk = null;
        try {
            var current = storage.getStorageSnapshot();
            disk = new InSAR4SMResourceSnapshot.StorageResources(Instant.now(),
                    current.totalBytes(), current.usableBytes());
        } catch (IOException | RuntimeException exception) {
            // Missing storage measurements must block admission.
        }
        var snapshot = new InSAR4SMResourceSnapshot(Instant.now(), hostSnapshot, dockerSnapshot, disk);
        return new Assessment(snapshot, recommendations.recommend(snapshot));
    }

    /** Recheck the current worker limit and the storage budget supplied by the caller. */
    public Admission validateStart(int workers, long requiredStorageBytes) {
        if (requiredStorageBytes <= 0) {
            throw new IllegalArgumentException("Required storage budget must be positive.");
        }
        var assessment = refresh();
        var snapshot = assessment.snapshot();
        var recommendation = assessment.recommendation();
        if (workers < 1) {
            return new Admission(false, assessment, "Select at least one worker.");
        }
        if (snapshot.host() == null) {
            return new Admission(false, assessment,
                    "Host readings unavailable. Check the host monitor and refresh.");
        }
        if (snapshot.docker() == null) {
            return new Admission(false, assessment,
                    "Docker readings unavailable. Check Docker and refresh.");
        }
        var disk = snapshot.storage();
        if (disk == null) {
            return new Admission(false, assessment,
                    "Unable to check disk space. Refresh and try again.");
        }
        if (!recommendation.allows(workers)) {
            int maximum = recommendation.maximumWorkers();
            if (maximum == 0) {
                return new Admission(false, assessment, recommendation.reason() + " Refresh and try again.");
            }
            String action = maximum == 1 ? "Select 1 worker." : "Select up to " + maximum + " workers.";
            return new Admission(false, assessment, action + " " + recommendation.reason());
        }
        if (disk.availableBytes() < requiredStorageBytes) {
            return new Admission(false, assessment, "Not enough disk space. Free up space and try again.");
        }
        return new Admission(true, assessment, "Resource admission checks passed.");
    }

    /** Throws rather than allowing execution with invalid or unavailable measurements. */
    public Assessment requireStart(int workers, long requiredStorageBytes) {
        var admission = validateStart(workers, requiredStorageBytes);
        if (!admission.allowed()) {
            throw new IllegalStateException(admission.reason());
        }
        return admission.assessment();
    }
}
