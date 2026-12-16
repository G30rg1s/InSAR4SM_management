package InSAR4SMCore.InSAR4SMWebInterface;

import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.AOIService;
import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.AOIRepository;
import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.GISCODataService;
import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.OSMLandDataService;

import InSAR4SMCore.InSAR4SMDataAcquisition.AdministrativeBoundaries.AdministrativeBoundaryService;

import InSAR4SMCore.InSAR4SMDataAcquisition.SoilGrids.SoilGridsAcquisitionService;

import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMExecutionService;

import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressService;
import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressSnapshot;

import jakarta.annotation.PreDestroy;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.*;

@Slf4j
@Service
@RequiredArgsConstructor
public class DashboardJobs {

    public static final String GISCO_JOB =
            "gisco-download";

    public static final String OSM_JOB =
            "osm-download";

    public static final String GRID_JOB =
            "grid-initialization";

    public static final String ADMINISTRATIVE_JOB =
            "administrative-boundaries";

    public static final String AOI_SELECTED_JOB =
            "aoi-selected";

    public static final String AOI_ALL_JOB =
            "aoi-all";

    public static final String SOILGRIDS_SELECTED_JOB =
            "soilgrids-selected";

    public static final String SOILGRIDS_ALL_JOB =
            "soilgrids-all";

    private final DashboardStore store;
    private final DashboardGeography geography;

    private final AOIService aois;
    private final AOIRepository aoiRepository;

    private final GISCODataService giscoDataService;
    private final OSMLandDataService osmLandDataService;

    private final AdministrativeBoundaryService
            administrativeBoundaryService;

    private final SoilGridsAcquisitionService
            soilGridsAcquisitionService;

    private final ProgressService progressService;

    // Lazy lookup: the execution service already depends on DashboardJobs.
    private final ObjectProvider<InSAR4SMExecutionService> executionServiceProvider;

    private final ExecutorService worker =
            Executors.newFixedThreadPool(4);

    private final Map<String, JobState> jobs =
            new ConcurrentHashMap<>();

    private volatile String latestJob;

    public record Status(
            String state,
            String task,
            long completed,
            long total,
            String message
    ) {}

    private record JobState(
            String key,
            String task,
            String state,
            long total,
            long startedAt,
            long finishedAt,
            String message
    ) {}

    public record JobSnapshot(
            String key,
            String task,
            String state,
            long completed,
            long total,
            Double percentage,
            double unitsPerSecond,
            String unit,
            long elapsedSeconds,
            Long estimatedRemainingSeconds,
            String message
    ) {}

    @FunctionalInterface
    private interface Work {

        void run() throws Exception;
    }

    // --------------------------------------------------
    // Job execution
    // --------------------------------------------------

    private Status start(
            String key,
            String name,
            long total,
            Work work
    ) {

        InSAR4SMExecutionService executionService =
                executionServiceProvider.getObject();

        // Use the same lifecycle monitor as scientific start/retry/resume
        // and management deletion. Publish RUNNING before releasing it.
        synchronized (executionService) {

            if (!supportingJobsAllowed(executionService.availability())) {

                throw new IllegalStateException(
                        "Wait until the scientific execution or authentication "
                                + "preflight has stopped and Docker confirms "
                                + "that no scientific containers are active."
                );
            }

            return startLocked(key, name, total, work);
        }
    }

    private static boolean supportingJobsAllowed(
            Map<String, Object> availability
    ) {

        return Boolean.FALSE.equals(availability.get("executionRunning"))
                && Boolean.FALSE.equals(availability.get("authenticationPreflightRunning"))
                && Boolean.TRUE.equals(availability.get("scientificContainersIdle"));
    }

    private Status startLocked(
            String key,
            String name,
            long total,
            Work work
    ) {

        if (isRunning(key)) {

            throw new IllegalStateException(
                    "This job is already running."
            );
        }

        validateJobDependencies(key);

        clearPreviousProgress(key);

        jobs.put(
                key,
                new JobState(
                        key,
                        name,
                        "RUNNING",
                        total,
                        System.nanoTime(),
                        0,
                        "Starting"
                )
        );

        latestJob = key;

        try {

            worker.submit(() -> {

                try {

                    log.info(
                            "Dashboard job started: {}",
                            name
                    );

                    work.run();

                    finishJob(
                            key,
                            "COMPLETED",
                            "Completed"
                    );

                    log.info(
                            "Dashboard job completed: {}",
                            name
                    );

                } catch (Exception ex) {

                    if (ex instanceof InterruptedException) {

                        Thread.currentThread().interrupt();
                    }

                    String message =
                            ex.getMessage() == null
                                    ? "Check management logs"
                                    : ex.getMessage();

                    finishJob(
                            key,
                            "FAILED",
                            message
                    );

                    log.error(
                            "Dashboard job failed: {}",
                            name,
                            ex
                    );
                }
            });

        } catch (RejectedExecutionException ex) {

            finishJob(
                    key,
                    "FAILED",
                    "Job executor is unavailable"
            );

            throw ex;
        }

        return toLegacyStatus(
                getJob(key)
        );
    }

    private void finishJob(
            String key,
            String state,
            String message
    ) {

        jobs.computeIfPresent(
                key,
                (k, old) -> new JobState(
                        old.key(),
                        old.task(),
                        state,
                        old.total(),
                        old.startedAt(),
                        System.nanoTime(),
                        message
                )
        );
    }

    // --------------------------------------------------
    // GISCO download
    // --------------------------------------------------

    public Status downloadGISCO() {

        return start(
                GISCO_JOB,
                "Download GISCO country boundaries",
                -1,
                geography::acquire
        );
    }

    // Compatibility with existing controller.

    public Status loadBoundaries() {

        return downloadGISCO();
    }

    // --------------------------------------------------
    // OSM download
    // --------------------------------------------------

    public Status downloadOSM() {

        return start(
                OSM_JOB,
                "Download OSM land polygons",
                -1,
                () -> osmLandDataService.acquireData()
        );
    }

    // --------------------------------------------------
    // Initialize European grid
    // --------------------------------------------------

    public Status initializeGrid() {

        return start(
                GRID_JOB,
                "Initialize European grid",
                -1,
                () -> aois.initializeAOIs()
        );
    }

    // --------------------------------------------------
    // Administrative boundaries
    // --------------------------------------------------

    public Status downloadAdministrativeBoundaries() {

        return start(
                ADMINISTRATIVE_JOB,
                "Download and initialize administrative boundaries",
                -1,
                () -> {

                    var result =
                            administrativeBoundaryService
                                    .initializeBoundaries();

                    log.info(
                            "Regional boundaries initialized. NUTS processed: {}. "
                                    + "Total visible boundaries (GISCO, ELSTAT, ONS): {}.",
                            result.nutsProcessed(),
                            result.totalBoundaries()
                    );
                }
        );
    }

    public boolean isAdministrativeRunning() {

        return isRunning(ADMINISTRATIVE_JOB)
                || administrativeBoundaryService.isRunning();
    }

    public Map<String, Object> getAdministrativeProgress() {

        return administrativeBoundaryService
                .getDetailedProgress();
    }

    // --------------------------------------------------
    // Download selected AOIs
    // --------------------------------------------------

    public Status prepareSelected(
            List<Long> input
    ) {

        List<Long> ids =
                validateSelectedIds(input);

        return start(
                AOI_SELECTED_JOB,
                "Download selected AOIs",
                ids.size(),
                () -> {

                    var result =
                            store.downloadSelected(ids);

                    if (result.failed() > 0) {

                        throw new IllegalStateException(
                                "AOI acquisition finished with "
                                        + result.failed()
                                        + " failures."
                        );
                    }
                }
        );
    }

    // --------------------------------------------------
    // Download all European AOIs
    // --------------------------------------------------

    public Status prepareAll() {

        return start(
                AOI_ALL_JOB,
                "Download all AOIs - Europe",
                store.total(),
                () -> {

                    var result =
                            store.downloadAll();

                    if (result.failed() > 0) {

                        throw new IllegalStateException(
                                "AOI acquisition finished with "
                                        + result.failed()
                                        + " failures."
                        );
                    }
                }
        );
    }

    // --------------------------------------------------
    // Download selected SoilGrids
    // --------------------------------------------------

    public Status downloadSelectedSoilGrids(
            List<Long> input
    ) {

        List<Long> ids =
                validateSelectedIds(input);

        return start(
                SOILGRIDS_SELECTED_JOB,
                "Download selected SoilGrids",
                ids.size(),
                () -> {

                    List<String> codes =
                            new ArrayList<>(ids.size());

                    for (Long id : ids) {

                        if (Thread.currentThread()
                                .isInterrupted()) {

                            throw new InterruptedException(
                                    "SoilGrids job interrupted."
                            );
                        }

                        var aoi =
                                aoiRepository.findById(id)
                                        .orElseThrow(
                                                () ->
                                                        new IllegalArgumentException(
                                                                "AOI not found: "
                                                                        + id
                                                        )
                                        );

                        codes.add(aoi.getCode());
                    }

                    var result =
                            soilGridsAcquisitionService
                                    .downloadSelected(codes);

                    if (result.failed() > 0) {

                        throw new IllegalStateException(
                                "SoilGrids acquisition finished with "
                                        + result.failed()
                                        + " failures."
                        );
                    }
                }
        );
    }

    // --------------------------------------------------
    // Download all European SoilGrids
    // --------------------------------------------------

    public Status downloadAllSoilGrids() {

        return start(
                SOILGRIDS_ALL_JOB,
                "Download all SoilGrids - Europe",
                store.total(),
                () -> {

                    var result =
                            soilGridsAcquisitionService
                                    .downloadAll();

                    if (result.failed() > 0) {

                        throw new IllegalStateException(
                                "SoilGrids acquisition finished with "
                                        + result.failed()
                                        + " failures."
                        );
                    }
                }
        );
    }

    // --------------------------------------------------
    // Job dependencies
    // --------------------------------------------------

    private void validateJobDependencies(
            String key
    ) {

        switch (key) {

            case GISCO_JOB -> {

                if (isRunning(GRID_JOB)
                        || aois.isInitializing()) {

                    throw new IllegalStateException(
                            "Geographic datasets cannot be modified "
                                    + "during grid initialization."
                    );
                }

                if (isAdministrativeRunning()) {

                    throw new IllegalStateException(
                            "GISCO country boundaries cannot be "
                                    + "modified during administrative "
                                    + "boundary initialization."
                    );
                }
            }

            case OSM_JOB -> {

                if (isRunning(GRID_JOB)
                        || aois.isInitializing()) {

                    throw new IllegalStateException(
                            "Geographic datasets cannot be modified "
                                    + "during grid initialization."
                    );
                }
            }

            case GRID_JOB -> {

                if (isRunning(GISCO_JOB)
                        || isRunning(OSM_JOB)) {

                    throw new IllegalStateException(
                            "Geographic downloads are still running."
                    );
                }

                if (!giscoDataService.isAvailable()) {

                    throw new IllegalStateException(
                            "Download GISCO first."
                    );
                }

                if (!osmLandDataService.isAvailable()) {

                    throw new IllegalStateException(
                            "Download OSM first."
                    );
                }

                if (aois.isInitializing()) {

                    throw new IllegalStateException(
                            "Grid initialization is already running."
                    );
                }

                if (aois.isInitialized()) {

                    throw new IllegalStateException(
                            "European AOI grid is already initialized."
                    );
                }
            }

            case ADMINISTRATIVE_JOB -> {

                if (isRunning(GISCO_JOB)) {

                    throw new IllegalStateException(
                            "GISCO country boundary download "
                                    + "is still running."
                    );
                }

                if (!giscoDataService.isAvailable()) {

                    throw new IllegalStateException(
                            "Download GISCO country boundaries first."
                    );
                }

                if (isAdministrativeRunning()) {

                    throw new IllegalStateException(
                            "Administrative boundary initialization "
                                    + "is already running."
                    );
                }

                // Check the persisted import revision, not just row count.
                // Legacy rows must remain eligible for a corrective import.
                if (administrativeBoundaryService.hasCurrentImport()) {

                    throw new IllegalStateException(
                            "The current administrative boundary import "
                                    + "is already initialized."
                    );
                }
            }

            case AOI_SELECTED_JOB, AOI_ALL_JOB -> {

                requireInitializedGrid();

                if (isRunning(AOI_SELECTED_JOB)
                        || isRunning(AOI_ALL_JOB)
                        || store.isRunning()) {

                    throw new IllegalStateException(
                            "An AOI acquisition is already running."
                    );
                }
            }

            case SOILGRIDS_SELECTED_JOB,
                 SOILGRIDS_ALL_JOB -> {

                requireInitializedGrid();

                if (isRunning(SOILGRIDS_SELECTED_JOB)
                        || isRunning(SOILGRIDS_ALL_JOB)
                        || soilGridsAcquisitionService
                        .isRunning()) {

                    throw new IllegalStateException(
                            "A SoilGrids acquisition is already running."
                    );
                }
            }

            default -> throw new IllegalArgumentException(
                    "Unknown dashboard job: " + key
            );
        }
    }

    private void requireInitializedGrid() {

        if (isRunning(GRID_JOB)
                || aois.isInitializing()
                || !aois.isInitialized()) {

            throw new IllegalStateException(
                    "Initialize the European AOI grid first."
            );
        }
    }

    private List<Long> validateSelectedIds(
            List<Long> input
    ) {

        if (input == null || input.isEmpty()) {

            throw new IllegalArgumentException(
                    "Select at least one AOI."
            );
        }

        if (input.stream()
                .anyMatch(id -> id == null || id <= 0)) {

            throw new IllegalArgumentException(
                    "Invalid AOI identifier."
            );
        }

        return List.copyOf(
                new LinkedHashSet<>(input)
        );
    }

    // --------------------------------------------------
    // Progress tracking
    // --------------------------------------------------

    private ProgressSnapshot getTaskProgress(
            String key
    ) {

        return switch (key) {

            case GISCO_JOB -> latestDatasetProgress(
                    giscoDataService.getDownloadProgress(),
                    giscoDataService.getExtractionProgress()
            );

            case OSM_JOB -> latestDatasetProgress(
                    osmLandDataService.getDownloadProgress(),
                    osmLandDataService.getExtractionProgress()
            );

            case GRID_JOB ->
                    aois.getProgress();

            case ADMINISTRATIVE_JOB ->
                    administrativeBoundaryService
                            .getProgress();

            case AOI_SELECTED_JOB ->
                    store.getSelectedProgress();

            case AOI_ALL_JOB ->
                    store.getAllProgress();

            case SOILGRIDS_SELECTED_JOB ->
                    soilGridsAcquisitionService
                            .getSelectedProgress();

            case SOILGRIDS_ALL_JOB ->
                    soilGridsAcquisitionService
                            .getAllProgress();

            default -> null;
        };
    }

    private ProgressSnapshot latestDatasetProgress(
            ProgressSnapshot download,
            ProgressSnapshot extraction
    ) {

        if (download != null
                && "RUNNING".equals(download.status())) {

            return download;
        }

        if (download != null
                && "FAILED".equals(download.status())) {

            return download;
        }

        if (extraction != null) {

            return extraction;
        }

        return download;
    }

    private void clearPreviousProgress(
            String key
    ) {

        switch (key) {

            case GISCO_JOB -> {

                progressService.clear(
                        giscoDataService.getDownloadProgressKey()
                );

                progressService.clear(
                        giscoDataService.getExtractionProgressKey()
                );
            }

            case OSM_JOB -> {

                progressService.clear(
                        osmLandDataService.getDownloadProgressKey()
                );

                progressService.clear(
                        osmLandDataService.getExtractionProgressKey()
                );
            }

            case GRID_JOB -> {

                progressService.clear(
                        AOIService.PROGRESS_KEY
                );
            }

            case ADMINISTRATIVE_JOB -> {

                Map<String, Object> previousProgress =
                        administrativeBoundaryService
                                .getDetailedProgress();

                for (Object value :
                        previousProgress.values()) {

                    if (value instanceof
                            ProgressSnapshot snapshot) {

                        progressService.clear(
                                snapshot.key()
                        );
                    }
                }
            }

            case AOI_SELECTED_JOB -> {

                progressService.clear(
                        DashboardStore.SELECTED_PROGRESS_KEY
                );
            }

            case AOI_ALL_JOB -> {

                progressService.clear(
                        DashboardStore.ALL_PROGRESS_KEY
                );
            }

            case SOILGRIDS_SELECTED_JOB -> {

                progressService.clear(
                        SoilGridsAcquisitionService
                                .SELECTED_PROGRESS_KEY
                );
            }

            case SOILGRIDS_ALL_JOB -> {

                progressService.clear(
                        SoilGridsAcquisitionService
                                .ALL_PROGRESS_KEY
                );
            }

            default -> {
            }
        }
    }

    // --------------------------------------------------
    // Job status
    // --------------------------------------------------

    public boolean isRunning(
            String key
    ) {

        JobState job = jobs.get(key);

        return job != null
                && "RUNNING".equals(job.state());
    }

    public JobSnapshot getJob(
            String key
    ) {

        JobState job = jobs.get(key);

        if (job == null) {

            return new JobSnapshot(
                    key,
                    key,
                    "IDLE",
                    0,
                    -1,
                    null,
                    0,
                    "",
                    0,
                    null,
                    "Ready"
            );
        }

        ProgressSnapshot progress =
                getTaskProgress(key);

        long end = job.finishedAt() == 0
                ? System.nanoTime()
                : job.finishedAt();

        long elapsedSeconds = Math.max(
                0,
                (end - job.startedAt())
                        / 1_000_000_000L
        );

        long completed = 0;
        long total = job.total();

        Double percentage = null;

        double speed = 0;

        String unit = "";

        Long eta = null;

        String message = job.message();

        if (progress != null) {

            completed = progress.processed();

            total = progress.total();

            percentage = progress.percentage();

            speed = progress.unitsPerSecond();

            unit = progress.unit();

            eta = progress.estimatedRemainingSeconds();

            if ("RUNNING".equals(job.state())) {

                message = progress.message();
            }
        }

        if ("COMPLETED".equals(job.state())) {

            percentage = 100.0;

            eta = 0L;

            if (total >= 0) {

                completed = total;
            }

            if (progress != null) {

                message = progress.message();
            }
        }

        if ("FAILED".equals(job.state())) {

            eta = null;
        }

        return new JobSnapshot(
                key,
                job.task(),
                job.state(),
                completed,
                total,
                percentage,
                speed,
                unit,
                elapsedSeconds,
                eta,
                message
        );
    }

    public List<JobSnapshot> getAllJobs() {

        return List.of(
                getJob(GISCO_JOB),
                getJob(OSM_JOB),
                getJob(GRID_JOB),
                getJob(ADMINISTRATIVE_JOB),
                getJob(AOI_SELECTED_JOB),
                getJob(AOI_ALL_JOB),
                getJob(SOILGRIDS_SELECTED_JOB),
                getJob(SOILGRIDS_ALL_JOB)
        );
    }

    // --------------------------------------------------
    // Availability and frontend button states
    // --------------------------------------------------

    /**
     * UI availability includes scientific execution state. The underlying
     * geographic availability method must remain independent: it is also
     * called by InSAR4SMExecutionService to validate scientific starts.
     */
    public Map<String, Object> getDashboardAvailability() {

        Map<String, Object> availability =
                new LinkedHashMap<>(
                        executionServiceProvider.getObject().availability()
                );

        boolean allowed = supportingJobsAllowed(availability);

        availability.put("supportingJobsAllowed", allowed);

        if (!allowed) {

            for (String key : List.of(
                    "canDownloadGISCO",
                    "canDownloadOSM",
                    "canInitializeGrid",
                    "canDownloadAdministrativeBoundaries",
                    "canDownloadAOIs",
                    "canDownloadSoilGrids"
            )) {

                availability.put(key, false);
            }
        }

        return availability;
    }

    public Map<String, Object> getAvailability() {

        boolean giscoAvailable =
                giscoDataService.isAvailable();

        boolean osmAvailable =
                osmLandDataService.isAvailable();

        boolean gridAvailable =
                aois.isInitialized();

        // Old imported rows are retained, but do not expose them as
        // current administrative data until the corrective import commits.
        boolean administrativeAvailable =
                administrativeBoundaryService
                        .hasCurrentImport();

        boolean administrativeUpdateRequired =
                !administrativeAvailable
                        && administrativeBoundaryService.hasImportedData();

        boolean gridRunning =
                isRunning(GRID_JOB)
                        || aois.isInitializing();

        boolean giscoRunning =
                isRunning(GISCO_JOB);

        boolean osmRunning =
                isRunning(OSM_JOB);

        boolean administrativeRunning =
                isAdministrativeRunning();

        boolean aoiRunning =
                isRunning(AOI_SELECTED_JOB)
                        || isRunning(AOI_ALL_JOB)
                        || store.isRunning();

        boolean soilgridsRunning =
                isRunning(SOILGRIDS_SELECTED_JOB)
                        || isRunning(SOILGRIDS_ALL_JOB)
                        || soilGridsAcquisitionService
                        .isRunning();

        Map<String, Object> availability =
                new LinkedHashMap<>();

        availability.put(
                "giscoAvailable",
                giscoAvailable
        );

        availability.put(
                "osmAvailable",
                osmAvailable
        );

        availability.put(
                "gridAvailable",
                gridAvailable
        );

        availability.put(
                "administrativeAvailable",
                administrativeAvailable
        );

        availability.put(
                "administrativeUpdateRequired",
                administrativeUpdateRequired
        );

        availability.put(
                "giscoRunning",
                giscoRunning
        );

        availability.put(
                "osmRunning",
                osmRunning
        );

        availability.put(
                "gridRunning",
                gridRunning
        );

        availability.put(
                "administrativeRunning",
                administrativeRunning
        );

        availability.put(
                "aoiRunning",
                aoiRunning
        );

        availability.put(
                "soilgridsRunning",
                soilgridsRunning
        );

        availability.put(
                "canDownloadGISCO",
                !giscoRunning
                        && !gridRunning
                        && !administrativeRunning
        );

        availability.put(
                "canDownloadOSM",
                !osmRunning && !gridRunning
        );

        availability.put(
                "canInitializeGrid",
                giscoAvailable
                        && osmAvailable
                        && !giscoRunning
                        && !osmRunning
                        && !gridRunning
                        && !gridAvailable
        );

        availability.put(
                "canDownloadAdministrativeBoundaries",
                giscoAvailable
                        && !giscoRunning
                        && !administrativeRunning
                        && !administrativeAvailable
        );

        availability.put(
                "canDownloadAOIs",
                gridAvailable
                        && !gridRunning
                        && !aoiRunning
        );

        availability.put(
                "canDownloadSoilGrids",
                gridAvailable
                        && !gridRunning
                        && !soilgridsRunning
        );

        return availability;
    }

    // --------------------------------------------------
    // Compatibility with existing controller
    // --------------------------------------------------

    public Status status() {

        String key = latestJob;

        if (key == null) {

            return new Status(
                    "IDLE",
                    "None",
                    0,
                    0,
                    "Ready"
            );
        }

        return toLegacyStatus(
                getJob(key)
        );
    }

    private Status toLegacyStatus(
            JobSnapshot snapshot
    ) {

        return new Status(
                snapshot.state(),
                snapshot.task(),
                snapshot.completed(),
                snapshot.total(),
                snapshot.message()
        );
    }

    // --------------------------------------------------
    // Shutdown
    // --------------------------------------------------

    @PreDestroy
    public void shutdown() {

        worker.shutdownNow();

        log.info(
                "Dashboard job executor stopped."
        );
    }
}
