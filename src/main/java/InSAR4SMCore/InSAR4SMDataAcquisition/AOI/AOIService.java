package InSAR4SMCore.InSAR4SMDataAcquisition.AOI;

import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressService;
import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressSnapshot;

import jakarta.persistence.EntityManager;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

@Slf4j
@Service
@RequiredArgsConstructor
public class AOIService {

    private static final int BATCH_SIZE = 1000;

    public static final String PROGRESS_KEY =
            "european-aoi-initialization";

    public static final String BOUNDARY_PROGRESS_KEY =
            "european-boundary-processing";

    public static final String STORAGE_PROGRESS_KEY =
            "european-aoi-storage";

    private final GISCODataService giscoDataService;
    private final OSMLandDataService osmLandDataService;

    private final EuropeBoundaryService europeBoundaryService;
    private final EuropeStudyAreaService europeStudyAreaService;

    private final AOILandGeometryService landGeometryService;
    private final AOIGridGenerator gridGenerator;

    private final AOIRepository aoiRepository;
    private final TransactionTemplate transactionTemplate;
    private final EntityManager entityManager;

    private final ProgressService progressService;

    public synchronized void initializeAOIs()
            throws IOException, InterruptedException {

        progressService.start(
                PROGRESS_KEY,
                "European AOI initialization",
                -1,
                "aois"
        );

        boolean transactionCommitted = false;

        try {

            long existingCount = aoiRepository.count();

            if (existingCount > 0) {

                progressService.start(
                        PROGRESS_KEY,
                        "European AOI initialization",
                        existingCount,
                        "aois"
                );

                progressService.skip(
                        PROGRESS_KEY,
                        "AOIs already initialized. Total: "
                                + existingCount
                );

                log.info(
                        "AOIs already initialized. Total AOIs: {}",
                        existingCount
                );

                return;
            }

            progressService.clear(BOUNDARY_PROGRESS_KEY);

            progressService.clear(
                    AOILandGeometryService.PROGRESS_KEY
            );

            progressService.clear(
                    AOIGridGenerator.PROGRESS_KEY
            );

            progressService.clear(STORAGE_PROGRESS_KEY);

            validateDependencies();

            log.info(
                    "Starting European AOI initialization."
            );

            // Stage 1: European boundary.

            progressService.start(
                    BOUNDARY_PROGRESS_KEY,
                    "Preparing European boundary",
                    -1,
                    "features"
            );

            progressService.update(
                    PROGRESS_KEY,
                    0,
                    "Preparing European boundary"
            );

            var europeBoundary =
                    europeBoundaryService.loadBoundary();

            var studyArea =
                    europeStudyAreaService.buildStudyArea(
                            europeBoundary
                    );

            progressService.complete(
                    BOUNDARY_PROGRESS_KEY,
                    "European study area prepared successfully"
            );

            // Stage 2: European land geometries.

            progressService.update(
                    PROGRESS_KEY,
                    0,
                    "Processing European land geometries"
            );

            var landGeometries =
                    landGeometryService.loadLandGeometries(
                            studyArea
                    );

            // Stage 3: Grid generation and database storage.

            progressService.update(
                    PROGRESS_KEY,
                    0,
                    "Generating and storing European AOIs"
            );

            progressService.start(
                    STORAGE_PROGRESS_KEY,
                    "Storing AOIs in PostGIS",
                    -1,
                    "aois"
            );

            AtomicLong flushedCount = new AtomicLong(0);

            transactionTemplate.executeWithoutResult(status -> {

                List<AOIEntity> batch =
                        new ArrayList<>(BATCH_SIZE);

                gridGenerator.generateGrid(
                        landGeometries,
                        aoi -> {

                            batch.add(aoi);

                            if (batch.size() >= BATCH_SIZE) {

                                saveBatch(
                                        batch,
                                        flushedCount
                                );
                            }
                        }
                );

                saveBatch(
                        batch,
                        flushedCount
                );

                if (flushedCount.get() == 0) {

                    throw new IllegalStateException(
                            "No AOIs generated."
                    );
                }

                progressService.update(
                        STORAGE_PROGRESS_KEY,
                        flushedCount.get(),
                        "Waiting for database transaction commit"
                );

                progressService.update(
                        PROGRESS_KEY,
                        flushedCount.get(),
                        "Finalizing European AOI initialization"
                );
            });

            transactionCommitted = true;

            long totalAOIs = aoiRepository.count();

            if (totalAOIs <= 0) {

                throw new IllegalStateException(
                        "No AOIs found after initialization."
                );
            }

            progressService.update(
                    STORAGE_PROGRESS_KEY,
                    totalAOIs,
                    "Database transaction committed successfully"
            );

            progressService.complete(
                    STORAGE_PROGRESS_KEY,
                    "Stored " + totalAOIs + " AOIs in PostGIS"
            );

            progressService.update(
                    PROGRESS_KEY,
                    totalAOIs,
                    "European AOI initialization completed"
            );

            progressService.complete(
                    PROGRESS_KEY,
                    "Initialization completed. Total AOIs: "
                            + totalAOIs
            );

            log.info(
                    "AOI initialization completed. Total AOIs: {}",
                    totalAOIs
            );

        } catch (InterruptedException e) {

            Thread.currentThread().interrupt();

            failInitialization(
                    "AOI initialization interrupted",
                    transactionCommitted
            );

            throw e;

        } catch (IOException | RuntimeException e) {

            failInitialization(
                    e.getMessage(),
                    transactionCommitted
            );

            log.error(
                    "European AOI initialization failed.",
                    e
            );

            throw e;
        }
    }

    private void validateDependencies() {

        if (!giscoDataService.isAvailable()) {

            throw new IllegalStateException(
                    "GISCO country boundaries are not available. "
                            + "Download GISCO first."
            );
        }

        if (!osmLandDataService.isAvailable()) {

            throw new IllegalStateException(
                    "OSM land polygons are not available. "
                            + "Download OSM first."
            );
        }
    }

    private void saveBatch(
            List<AOIEntity> batch,
            AtomicLong flushedCount
    ) {

        if (batch.isEmpty()) {
            return;
        }

        int batchSize = batch.size();

        aoiRepository.saveAllAndFlush(batch);

        entityManager.clear();

        batch.clear();

        long totalFlushed =
                flushedCount.addAndGet(batchSize);

        progressService.update(
                STORAGE_PROGRESS_KEY,
                totalFlushed,
                "Flushed " + totalFlushed
                        + " AOIs. Pending transaction commit."
        );

        progressService.update(
                PROGRESS_KEY,
                totalFlushed,
                "Generating and storing European AOIs"
        );

        if (totalFlushed % 10000 == 0) {

            log.info(
                    "AOIs flushed to PostGIS: {}",
                    totalFlushed
            );
        }
    }

    private void failInitialization(
            String message,
            boolean transactionCommitted
    ) {

        progressService.fail(
                PROGRESS_KEY,
                message
        );

        failIfRunning(
                BOUNDARY_PROGRESS_KEY,
                message
        );

        failIfRunning(
                AOILandGeometryService.PROGRESS_KEY,
                message
        );

        failIfRunning(
                AOIGridGenerator.PROGRESS_KEY,
                message
        );

        if (transactionCommitted) {

            failIfRunning(
                    STORAGE_PROGRESS_KEY,
                    "Transaction committed, but final verification failed: "
                            + message
            );

        } else {

            failIfRunning(
                    STORAGE_PROGRESS_KEY,
                    "Storage did not complete successfully: "
                            + message
            );
        }
    }

    private void failIfRunning(
            String key,
            String message
    ) {

        ProgressSnapshot snapshot =
                progressService.get(key);

        if (snapshot != null
                && "RUNNING".equals(snapshot.status())) {

            progressService.fail(
                    key,
                    message
            );
        }
    }

    public boolean isInitialized() {

        return aoiRepository.count() > 0;
    }

    public boolean canInitialize() {

        return !isInitialized()
                && giscoDataService.isAvailable()
                && osmLandDataService.isAvailable()
                && !isInitializing();
    }

    public boolean isInitializing() {

        ProgressSnapshot snapshot =
                progressService.get(PROGRESS_KEY);

        return snapshot != null
                && "RUNNING".equals(snapshot.status());
    }

    public long getTotalAOIs() {

        return aoiRepository.count();
    }

    public ProgressSnapshot getProgress() {

        return progressService.get(PROGRESS_KEY);
    }

    public ProgressSnapshot getBoundaryProgress() {

        return progressService.get(
                BOUNDARY_PROGRESS_KEY
        );
    }

    public ProgressSnapshot getStorageProgress() {

        return progressService.get(
                STORAGE_PROGRESS_KEY
        );
    }
}