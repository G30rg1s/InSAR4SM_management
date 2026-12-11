package InSAR4SMCore.InSAR4SMDataAcquisition.SoilGrids;

import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.AOIEntity;
import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.AOIRepository;

import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressService;
import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressSnapshot;

import InSAR4SMCore.InSAR4SMWebInterface.DashboardStore;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Service
@RequiredArgsConstructor
public class SoilGridsAcquisitionService {

    public static final String SELECTED_PROGRESS_KEY =
            "soilgrids-selected";

    public static final String ALL_PROGRESS_KEY =
            "soilgrids-all";

    private static final int PAGE_SIZE = 200;

    private final AOIRepository aoiRepository;
    private final SoilGridsDataService soilGridsDataService;
    private final ProgressService progressService;
    private final DashboardStore dashboardStore;

    private final AtomicBoolean running =
            new AtomicBoolean(false);

    @Value("${insar4sm.soilgrids.max-attempts:3}")
    private int maxAttempts;

    @Value("${insar4sm.soilgrids.retry-delay-ms:5000}")
    private long retryDelayMs;

    @Value("${insar4sm.soilgrids.download-delay-ms:2000}")
    private long downloadDelayMs;

    private static class AcquisitionCounters {

        long processed;
        long downloaded;
        long skipped;
        long failed;
        long total;

        long downloadTimeNanos;

        String currentAOI;
    }

    public record AcquisitionResult(

            long total,
            long processed,
            long downloaded,
            long skipped,
            long failed

    ) {}

    // --------------------------------------------------
    // Download selected SoilGrids
    // --------------------------------------------------

    public AcquisitionResult downloadSelected(
            Collection<String> aoiCodes
    ) throws InterruptedException {

        if (aoiCodes == null || aoiCodes.isEmpty()) {

            throw new IllegalArgumentException(
                    "No AOIs selected."
            );
        }

        Set<String> uniqueCodes =
                new LinkedHashSet<>(aoiCodes);

        if (uniqueCodes.stream()
                .anyMatch(code -> code == null || code.isBlank())) {

            throw new IllegalArgumentException(
                    "Invalid AOI code."
            );
        }

        String key = SELECTED_PROGRESS_KEY;

        acquireExecutionLock();

        try {

            validateConfiguration();

            AcquisitionCounters counters =
                    new AcquisitionCounters();

            counters.total = uniqueCodes.size();

            progressService.start(
                    key,
                    "Downloading selected SoilGrids",
                    counters.total,
                    "aois"
            );

            for (String code : uniqueCodes) {

                checkInterrupted();

                var optionalAOI =
                        aoiRepository.findByCode(code);

                if (optionalAOI.isEmpty()) {

                    counters.currentAOI = code;
                    counters.failed++;
                    counters.processed++;

                    log.warn(
                            "AOI not found: {}",
                            code
                    );

                    updateProgress(
                            key,
                            counters
                    );

                    continue;
                }

                processAOI(
                        optionalAOI.get(),
                        key,
                        counters
                );
            }

            return finish(
                    key,
                    counters
            );

        } catch (InterruptedException e) {

            Thread.currentThread().interrupt();

            progressService.fail(
                    key,
                    "Selected SoilGrids acquisition interrupted"
            );

            throw e;

        } catch (RuntimeException e) {

            progressService.fail(
                    key,
                    e.getMessage()
            );

            throw e;

        } finally {

            running.set(false);
        }
    }

    // --------------------------------------------------
    // Download all European SoilGrids
    // --------------------------------------------------

    public AcquisitionResult downloadAll()
            throws InterruptedException {

        String key = ALL_PROGRESS_KEY;

        acquireExecutionLock();

        try {

            validateConfiguration();

            long total = aoiRepository.count();

            if (total <= 0) {

                throw new IllegalStateException(
                        "European AOI grid is not initialized."
                );
            }

            AcquisitionCounters counters =
                    new AcquisitionCounters();

            counters.total = total;

            progressService.start(
                    key,
                    "Downloading all European SoilGrids",
                    total,
                    "aois"
            );

            int pageNumber = 0;

            while (true) {

                checkInterrupted();

                var page = aoiRepository.findAll(
                        PageRequest.of(
                                pageNumber,
                                PAGE_SIZE,
                                Sort.by(
                                        Sort.Direction.ASC,
                                        "id"
                                )
                        )
                );

                if (page.isEmpty()) {

                    break;
                }

                for (AOIEntity aoi : page.getContent()) {

                    checkInterrupted();

                    processAOI(
                            aoi,
                            key,
                            counters
                    );
                }

                if (!page.hasNext()) {

                    break;
                }

                pageNumber++;
            }

            if (counters.processed != counters.total) {

                throw new IllegalStateException(
                        "AOI count changed during acquisition."
                );
            }

            return finish(
                    key,
                    counters
            );

        } catch (InterruptedException e) {

            Thread.currentThread().interrupt();

            progressService.fail(
                    key,
                    "European SoilGrids acquisition interrupted"
            );

            throw e;

        } catch (RuntimeException e) {

            progressService.fail(
                    key,
                    e.getMessage()
            );

            log.error(
                    "European SoilGrids acquisition failed.",
                    e
            );

            throw e;

        } finally {

            running.set(false);
        }
    }

    // --------------------------------------------------
    // Process a single AOI
    // --------------------------------------------------

    private void processAOI(
            AOIEntity aoi,
            String key,
            AcquisitionCounters counters
    ) throws InterruptedException {

        counters.currentAOI = aoi.getCode();

        updateProgress(
                key,
                counters
        );

        long startedAt = System.nanoTime();

        long pauseAfterProcessing = 0;

        try {

            var result = acquireWithRetry(aoi);

            // Update availability only after the files
            // have been successfully acquired or validated.

            dashboardStore.markSoilGridsAvailable(
                    aoi.getId()
            );

            if (result ==
                    SoilGridsDataService.DownloadResult.SKIPPED) {

                counters.skipped++;

            } else {

                counters.downloaded++;

                pauseAfterProcessing = downloadDelayMs;

                counters.downloadTimeNanos +=
                        System.nanoTime() - startedAt;

                counters.downloadTimeNanos +=
                        downloadDelayMs * 1_000_000L;
            }

        } catch (InterruptedException e) {

            refreshAvailability(aoi);

            throw e;

        } catch (IOException | RuntimeException e) {

            counters.failed++;

            log.error(
                    "SoilGrids acquisition failed for {}",
                    aoi.getCode(),
                    e
            );

            // Check whether valid files still exist.
            // Remove outdated availability information
            // if the dataset is incomplete.

            refreshAvailability(aoi);

            pauseAfterProcessing = retryDelayMs;

        } finally {

            // Keep aggregate progress instead of storing
            // hundreds of thousands of individual records.

            progressService.clear(
                    soilGridsDataService.getProgressKey(
                            aoi.getCode()
                    )
            );
        }

        counters.processed++;

        updateProgress(
                key,
                counters
        );

        log.info(
                "SoilGrids progress: {} / {}. "
                        + "Downloaded: {}. "
                        + "Skipped: {}. "
                        + "Failed: {}.",
                counters.processed,
                counters.total,
                counters.downloaded,
                counters.skipped,
                counters.failed
        );

        pause(pauseAfterProcessing);
    }

    // --------------------------------------------------
    // Refresh availability in PostGIS
    // --------------------------------------------------

    private void refreshAvailability(
            AOIEntity aoi
    ) {

        try {

            boolean available =
                    dashboardStore.refreshSoilGridsStatus(aoi);

            log.debug(
                    "SoilGrids availability for {}: {}",
                    aoi.getCode(),
                    available
            );

        } catch (RuntimeException e) {

            log.error(
                    "Failed to update SoilGrids availability for {}",
                    aoi.getCode(),
                    e
            );
        }
    }

    // --------------------------------------------------
    // Download with retry
    // --------------------------------------------------

    private SoilGridsDataService.DownloadResult acquireWithRetry(
            AOIEntity aoi
    ) throws IOException, InterruptedException {

        for (int attempt = 1;
             attempt <= maxAttempts;
             attempt++) {

            checkInterrupted();

            try {

                return soilGridsDataService.acquireData(aoi);

            } catch (IOException e) {

                if (attempt == maxAttempts) {

                    throw e;
                }

                long delay =
                        retryDelayMs * attempt;

                log.warn(
                        "SoilGrids retry for {}. "
                                + "Attempt: {} / {}. "
                                + "Retry delay: {} ms.",
                        aoi.getCode(),
                        attempt + 1,
                        maxAttempts,
                        delay
                );

                pause(delay);
            }
        }

        throw new IOException(
                "SoilGrids acquisition attempts exhausted."
        );
    }

    // --------------------------------------------------
    // Aggregate progress
    // --------------------------------------------------

    private void updateProgress(
            String key,
            AcquisitionCounters counters
    ) {

        long remaining = Math.max(
                0,
                counters.total - counters.processed
        );

        String message =
                "Current AOI: " + counters.currentAOI
                        + " | Processed: " + counters.processed
                        + " / " + counters.total
                        + " | Downloaded: " + counters.downloaded
                        + " | Skipped: " + counters.skipped
                        + " | Failed: " + counters.failed
                        + " | Remaining: " + remaining;

        Long downloadETA =
                calculateDownloadETA(counters);

        if (downloadETA != null) {

            message +=
                    " | ETA if all remaining AOIs require download: "
                            + downloadETA
                            + " seconds";
        }

        progressService.update(
                key,
                counters.processed,
                message
        );
    }

    // --------------------------------------------------
    // Estimated remaining download time
    // --------------------------------------------------

    private Long calculateDownloadETA(
            AcquisitionCounters counters
    ) {

        if (counters.downloaded == 0) {

            return null;
        }

        long remaining = Math.max(
                0,
                counters.total - counters.processed
        );

        double averageDownloadSeconds =
                counters.downloadTimeNanos
                        / 1_000_000_000.0
                        / counters.downloaded;

        return (long) Math.ceil(
                remaining * averageDownloadSeconds
        );
    }

    // --------------------------------------------------
    // Complete acquisition
    // --------------------------------------------------

    private AcquisitionResult finish(
            String key,
            AcquisitionCounters counters
    ) {

        String message =
                "Processed: " + counters.processed
                        + " / " + counters.total
                        + " | Downloaded: " + counters.downloaded
                        + " | Skipped: " + counters.skipped
                        + " | Failed: " + counters.failed;

        progressService.update(
                key,
                counters.processed,
                message
        );

        if (counters.failed > 0) {

            progressService.fail(
                    key,
                    "Finished with errors. " + message
            );

            log.warn(
                    "SoilGrids acquisition finished with errors. {}",
                    message
            );

        } else {

            progressService.complete(
                    key,
                    message
            );

            log.info(
                    "SoilGrids acquisition completed. {}",
                    message
            );
        }

        return new AcquisitionResult(
                counters.total,
                counters.processed,
                counters.downloaded,
                counters.skipped,
                counters.failed
        );
    }

    // --------------------------------------------------
    // Execution lock
    // --------------------------------------------------

    private void acquireExecutionLock() {

        if (!running.compareAndSet(false, true)) {

            throw new IllegalStateException(
                    "A SoilGrids acquisition is already running."
            );
        }
    }

    // --------------------------------------------------
    // Configuration validation
    // --------------------------------------------------

    private void validateConfiguration() {

        if (maxAttempts < 1
                || retryDelayMs < 0
                || downloadDelayMs < 0) {

            throw new IllegalStateException(
                    "Invalid SoilGrids acquisition configuration."
            );
        }
    }

    // --------------------------------------------------
    // Interruption and delay
    // --------------------------------------------------

    private void checkInterrupted()
            throws InterruptedException {

        if (Thread.currentThread().isInterrupted()) {

            throw new InterruptedException(
                    "SoilGrids acquisition interrupted."
            );
        }
    }

    private void pause(
            long milliseconds
    ) throws InterruptedException {

        if (milliseconds > 0) {

            Thread.sleep(milliseconds);
        }
    }

    // --------------------------------------------------
    // Public execution status
    // --------------------------------------------------

    public boolean isRunning() {

        return running.get();
    }

    public ProgressSnapshot getSelectedProgress() {

        return progressService.get(
                SELECTED_PROGRESS_KEY
        );
    }

    public ProgressSnapshot getAllProgress() {

        return progressService.get(
                ALL_PROGRESS_KEY
        );
    }
}