package InSAR4SMCore.InSAR4SMExecution.Acquisition;

import java.time.Instant;
import java.time.LocalDate;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.HashMap;
import java.util.Comparator;
import InSAR4SMCore.InSAR4SMExecution.Acquisition.DryAcquisitionSearchService.TrackAssessment;
import InSAR4SMCore.InSAR4SMExecution.Acquisition.InSAR4SMDataBatchService.BatchInputs;
import InSAR4SMCore.InSAR4SMExecution.Acquisition.InSAR4SMDataBatchService.CoverageAssessment;

public class InSAR4SMDataBatch {

    public enum Status {
        CREATED,
        ACQUIRING,
        READY,
        PROCESSING,
        CLEANUP_PENDING,
        CLEANED,
        FAILED
    }

    private final UUID batchId;

    private final UUID jobId;

    private final long initialAoiId;

    private final String initialAoiCode;

    private final LocalDate targetDate;

    private final Instant createdAt;

    private Instant updatedAt;

    private Instant completedAt;

    private Instant historicalStart;

    private Instant historicalEnd;

    private Status status;

    private boolean demAvailable;

    private boolean era5Available;

    private boolean sarAvailable;

    private final Set<Long> fullyCoveredAoiIds =
            new LinkedHashSet<>();

    private final Set<Long> partiallyCoveredAoiIds =
            new LinkedHashSet<>();

    private final Set<Long> uncoveredAoiIds =
            new LinkedHashSet<>();

    private final Set<Long> processedAoiIds =
            new LinkedHashSet<>();

    private List<Path> importedFiles = List.of();
    private record Checked(BatchInputs inputs, String code, String image, CoverageAssessment assessment) {}
    private final Map<Long, Checked> checks = new HashMap<>();

    synchronized void setImportedFiles(List<Path> files) {
        ensureNoActiveAois();
        if (status != Status.ACQUIRING) throw new IllegalStateException("Batch is not acquiring");
        importedFiles = List.copyOf(files);
    }

    synchronized List<Path> importedFiles() { return importedFiles; }

    synchronized CoverageAssessment checked(long id, BatchInputs inputs, String code, String image) {
        Checked check = checks.get(id);
        return check != null && check.inputs().equals(inputs) && Objects.equals(check.code(), code)
                && Objects.equals(check.image(), image) ? check.assessment() : null;
    }

    synchronized void remember(long id, BatchInputs inputs, String code, String image, CoverageAssessment assessment) {
        if (assessment.fullyCovered()) {
            markFullyCovered(id);
            if (!processedAoiIds.contains(id)) checks.put(id, new Checked(inputs, code, image, assessment));
        } else {
            removeCandidate(id);
        }
    }

    public enum TrackOutcome { SUCCESS, INSUFFICIENT_DATA }
    private final Map<String, Map<Long, TrackOutcome>> outcomes = new HashMap<>();

    public synchronized void recordTrackOutcome(long aoiId, String trackId, TrackOutcome outcome) {
        ensureMutable();
        validateAoiId(aoiId);
        if (trackId == null || trackId.isBlank()) throw new IllegalArgumentException("Track ID is required");
        outcomes.computeIfAbsent(trackId, key -> new HashMap<>())
                .put(aoiId, Objects.requireNonNull(outcome));
    }

    public synchronized List<TrackAssessment> rankEligibleTracks(List<TrackAssessment> eligible) {
        Map<String, Integer> successes = new HashMap<>();
        Map<String, Integer> failures = new HashMap<>();
        outcomes.forEach((track, observations) -> observations.values().forEach(outcome ->
                (outcome == TrackOutcome.SUCCESS ? successes : failures).merge(track, 1, Integer::sum)));
        return eligible.stream().sorted(Comparator.comparingInt(TrackAssessment::getDryAcquisitionCount)
                .reversed().thenComparing(Comparator.comparingInt(TrackAssessment::getTotalAcquisitionCount).reversed())
                .thenComparingInt(t -> -successes.getOrDefault(t.trackId(), 0))
                .thenComparingInt(t -> failures.getOrDefault(t.trackId(), 0))
                .thenComparing(TrackAssessment::trackId)).toList();
    }

    public synchronized Map<String, Map<Long, TrackOutcome>> trackHistory() {
        Map<String, Map<Long, TrackOutcome>> snapshot = new HashMap<>();
        outcomes.forEach((track, observations) -> snapshot.put(track, Map.copyOf(observations)));
        return Map.copyOf(snapshot);
    }

    // In-memory leases; durable reservations belong to the scheduler/repository.
    private final Set<Long> activeAoiIds = new LinkedHashSet<>();

    public synchronized boolean tryAcquireAoi(long aoiId) {
        validateAoiId(aoiId);
        ensureMutable();
        if (!isReady() || processedAoiIds.contains(aoiId)) return false;
        if (!activeAoiIds.add(aoiId)) return false;
        touch();
        return true;
    }

    public synchronized void releaseAoi(long aoiId) {
        validateAoiId(aoiId);
        if (activeAoiIds.remove(aoiId)) touch();
    }

    public synchronized Set<Long> getActiveAoiIds() {
        return Set.copyOf(activeAoiIds);
    }

    public synchronized boolean hasActiveAois() {
        return !activeAoiIds.isEmpty();
    }

    private void ensureNoActiveAois() {
        if (hasActiveAois()) {
            throw new IllegalStateException("Batch still has active AOI workers.");
        }
    }

    public InSAR4SMDataBatch(
            UUID jobId,
            long initialAoiId,
            String initialAoiCode,
            LocalDate targetDate) {

        this(
                UUID.randomUUID(),
                jobId,
                initialAoiId,
                initialAoiCode,
                targetDate
        );
    }

    public InSAR4SMDataBatch(
            UUID batchId,
            UUID jobId,
            long initialAoiId,
            String initialAoiCode,
            LocalDate targetDate) {

        this.batchId = Objects.requireNonNull(
                batchId,
                "Batch ID is required."
        );

        this.jobId = Objects.requireNonNull(
                jobId,
                "Job ID is required."
        );

        if (initialAoiId <= 0) {

            throw new IllegalArgumentException(
                    "Invalid initial AOI ID."
            );
        }

        if (initialAoiCode == null
                || initialAoiCode.isBlank()) {

            throw new IllegalArgumentException(
                    "Initial AOI code is required."
            );
        }

        this.initialAoiId = initialAoiId;

        this.initialAoiCode = initialAoiCode;

        this.targetDate = Objects.requireNonNull(
                targetDate,
                "Target date is required."
        );

        this.createdAt = Instant.now();

        this.updatedAt = createdAt;

        this.status = Status.CREATED;
    }

    public UUID getBatchId() {
        return batchId;
    }

    public UUID getJobId() {
        return jobId;
    }

    public long getInitialAoiId() {
        return initialAoiId;
    }

    public String getInitialAoiCode() {
        return initialAoiCode;
    }

    public LocalDate getTargetDate() {
        return targetDate;
    }

    public String getSensor() {
        return "NISAR";
    }

    public String getPolarization() {
        return "HH";
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public synchronized Instant getUpdatedAt() {
        return updatedAt;
    }

    public synchronized Instant getCompletedAt() {
        return completedAt;
    }

    public synchronized Instant getHistoricalStart() {
        return historicalStart;
    }

    public synchronized Instant getHistoricalEnd() {
        return historicalEnd;
    }

    public synchronized Status getStatus() {
        return status;
    }

    public synchronized void setHistoricalPeriod(
            Instant historicalStart,
            Instant historicalEnd) {

        ensureMutable();
        ensureNoActiveAois();

        Objects.requireNonNull(
                historicalStart,
                "Historical start is required."
        );

        Objects.requireNonNull(
                historicalEnd,
                "Historical end is required."
        );

        if (!historicalStart.isBefore(historicalEnd)) {

            throw new IllegalArgumentException(
                    "Invalid historical period."
            );
        }

        if (!Objects.equals(
                this.historicalStart,
                historicalStart
        ) || !Objects.equals(
                this.historicalEnd,
                historicalEnd
        )) {

            this.historicalStart = historicalStart;

            this.historicalEnd = historicalEnd;

            invalidateCoverage();
        }

        touch();
    }

    public synchronized boolean isDemAvailable() {
        return demAvailable;
    }

    public synchronized void setDemAvailable(
            boolean demAvailable) {

        ensureMutable();
        ensureNoActiveAois();

        this.demAvailable = demAvailable;

        invalidateCoverage();

        touch();
    }

    public synchronized boolean isEra5Available() {
        return era5Available;
    }

    public synchronized void setEra5Available(
            boolean era5Available) {

        ensureMutable();
        ensureNoActiveAois();

        this.era5Available = era5Available;

        invalidateCoverage();

        touch();
    }

    public synchronized boolean isSarAvailable() {
        return sarAvailable;
    }

    public synchronized void setSarAvailable(
            boolean sarAvailable) {

        ensureMutable();
        ensureNoActiveAois();

        this.sarAvailable = sarAvailable;

        invalidateCoverage();

        touch();
    }

    public synchronized boolean hasAllRequiredDatasets() {

        return demAvailable
                && era5Available
                && sarAvailable;
    }

    public synchronized boolean isReady() {

        return hasAllRequiredDatasets()

                && historicalStart != null

                && historicalEnd != null

                && (status == Status.READY
                || status == Status.PROCESSING);
    }

    public synchronized void markAcquiring() {

        ensureMutable();
        ensureNoActiveAois();

        status = Status.ACQUIRING;

        invalidateCoverage();

        touch();
    }

    public synchronized void markReady() {

        ensureMutable();

        if (!hasAllRequiredDatasets()
                || historicalStart == null
                || historicalEnd == null) {

            throw new IllegalStateException(
                    "Batch datasets are incomplete."
            );
        }

        status = Status.READY;

        touch();
    }

    public synchronized void markProcessing() {

        if (!isReady()) {

            throw new IllegalStateException(
                    "Batch is not ready for processing."
            );
        }

        status = Status.PROCESSING;

        touch();
    }

    public synchronized void markFullyCovered(
            long aoiId) {

        validateAoiId(aoiId);

        ensureMutable();

        if (!isReady()) {

            throw new IllegalStateException(
                    "Batch datasets are not ready."
            );
        }

        if (processedAoiIds.contains(aoiId)) {
            return;
        }

        partiallyCoveredAoiIds.remove(aoiId);

        uncoveredAoiIds.remove(aoiId);

        fullyCoveredAoiIds.add(aoiId);

        touch();
    }

    public synchronized void markPartiallyCovered(
            long aoiId) {

        validateAoiId(aoiId);

        ensureMutable();
        checks.remove(aoiId);

        if (processedAoiIds.contains(aoiId)) {
            return;
        }

        fullyCoveredAoiIds.remove(aoiId);

        uncoveredAoiIds.remove(aoiId);

        partiallyCoveredAoiIds.add(aoiId);

        touch();
    }

    public synchronized void markUncovered(
            long aoiId) {

        validateAoiId(aoiId);

        ensureMutable();
        checks.remove(aoiId);

        if (processedAoiIds.contains(aoiId)) {
            return;
        }

        fullyCoveredAoiIds.remove(aoiId);

        partiallyCoveredAoiIds.remove(aoiId);

        uncoveredAoiIds.add(aoiId);

        touch();
    }

    public synchronized void markProcessed(
            long aoiId) {

        validateAoiId(aoiId);

        ensureMutable();
        checks.remove(aoiId);

        if (!fullyCoveredAoiIds.contains(aoiId)) {

            throw new IllegalStateException(
                    "AOI has not been confirmed as fully covered."
            );
        }

        fullyCoveredAoiIds.remove(aoiId);

        partiallyCoveredAoiIds.remove(aoiId);

        uncoveredAoiIds.remove(aoiId);

        processedAoiIds.add(aoiId);

        touch();
    }

    public synchronized void removeCandidate(
            long aoiId) {

        validateAoiId(aoiId);

        ensureMutable();
        checks.remove(aoiId);

        fullyCoveredAoiIds.remove(aoiId);

        partiallyCoveredAoiIds.remove(aoiId);

        uncoveredAoiIds.remove(aoiId);

        touch();
    }

    public synchronized boolean isFullyCovered(
            long aoiId) {

        return fullyCoveredAoiIds.contains(aoiId);
    }

    public synchronized boolean isPartiallyCovered(
            long aoiId) {

        return partiallyCoveredAoiIds.contains(aoiId);
    }

    public synchronized boolean isUncovered(
            long aoiId) {

        return uncoveredAoiIds.contains(aoiId);
    }

    public synchronized boolean isProcessed(
            long aoiId) {

        return processedAoiIds.contains(aoiId);
    }

    public synchronized boolean hasPendingCoveredAois() {

        return !fullyCoveredAoiIds.isEmpty();
    }

    public synchronized Set<Long> getFullyCoveredAoiIds() {

        return Set.copyOf(fullyCoveredAoiIds);
    }

    public synchronized Set<Long> getPartiallyCoveredAoiIds() {

        return Set.copyOf(partiallyCoveredAoiIds);
    }

    public synchronized Set<Long> getUncoveredAoiIds() {

        return Set.copyOf(uncoveredAoiIds);
    }

    public synchronized Set<Long> getProcessedAoiIds() {

        return Set.copyOf(processedAoiIds);
    }

    public synchronized int getFullyCoveredAoiCount() {

        return fullyCoveredAoiIds.size();
    }

    public synchronized int getPartiallyCoveredAoiCount() {

        return partiallyCoveredAoiIds.size();
    }

    public synchronized int getUncoveredAoiCount() {

        return uncoveredAoiIds.size();
    }

    public synchronized int getProcessedAoiCount() {

        return processedAoiIds.size();
    }

    public synchronized void invalidateCoverage() {

        ensureMutable();
        ensureNoActiveAois();

        checks.clear();
        fullyCoveredAoiIds.clear();

        partiallyCoveredAoiIds.clear();

        uncoveredAoiIds.clear();

        touch();
    }

    public synchronized void markCleanupPending() {

        ensureNoActiveAois();

        if (status == Status.CLEANED) {
            return;
        }

        if (hasPendingCoveredAois()) {

            throw new IllegalStateException(
                    "Batch still contains pending covered AOIs."
            );
        }

        status = Status.CLEANUP_PENDING;

        touch();
    }

    public synchronized void markCleaned() {

        ensureNoActiveAois();

        if (status == Status.CLEANED) {
            return;
        }

        if (status != Status.CLEANUP_PENDING) {

            throw new IllegalStateException(
                    "Batch cleanup has not been requested."
            );
        }

        demAvailable = false;

        era5Available = false;

        sarAvailable = false;

        checks.clear();
        fullyCoveredAoiIds.clear();

        partiallyCoveredAoiIds.clear();

        uncoveredAoiIds.clear();

        importedFiles = List.of();
        outcomes.clear();
        status = Status.CLEANED;

        completedAt = Instant.now();

        touch();
    }

    public synchronized void markFailed() {

        if (status == Status.CLEANED
                || status == Status.CLEANUP_PENDING) {

            throw new IllegalStateException(
                    "Batch is being cleaned or has been cleaned."
            );
        }

        status = Status.FAILED;

        touch();
    }

    public synchronized boolean isCleaned() {

        return status == Status.CLEANED;
    }

    public synchronized boolean isFailed() {

        return status == Status.FAILED;
    }

    private void validateAoiId(long aoiId) {

        if (aoiId <= 0) {

            throw new IllegalArgumentException(
                    "Invalid AOI ID."
            );
        }
    }

    private void ensureMutable() {

        if (status == Status.CLEANED
                || status == Status.CLEANUP_PENDING) {

            throw new IllegalStateException(
                    "Batch is being cleaned or has already been cleaned."
            );
        }
    }

    private void touch() {

        updatedAt = Instant.now();
    }
}