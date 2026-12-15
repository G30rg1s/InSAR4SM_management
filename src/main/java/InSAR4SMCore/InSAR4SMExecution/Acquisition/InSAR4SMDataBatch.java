package InSAR4SMCore.InSAR4SMExecution.Acquisition;

import java.time.Instant;
import java.time.LocalDate;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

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

        fullyCoveredAoiIds.clear();

        partiallyCoveredAoiIds.clear();

        uncoveredAoiIds.clear();

        touch();
    }

    public synchronized void markCleanupPending() {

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

        fullyCoveredAoiIds.clear();

        partiallyCoveredAoiIds.clear();

        uncoveredAoiIds.clear();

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