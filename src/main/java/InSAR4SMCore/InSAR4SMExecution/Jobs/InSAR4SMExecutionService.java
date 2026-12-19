package InSAR4SMCore.InSAR4SMExecution.Jobs;

import InSAR4SMCore.InSAR4SMExecution.Authentication.InSAR4SMAuthenticationService;
import InSAR4SMCore.InSAR4SMExecution.Configuration.*;
import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMContainerService;
import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.AOIRepository;
import InSAR4SMCore.InSAR4SMDataAcquisition.SoilGrids.SoilGridsDataService;
import InSAR4SMCore.InSAR4SMWebInterface.DashboardJobs;
import InSAR4SMCore.InSAR4SMWebInterface.DashboardStore;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMAOIExecution.Stage;
import InSAR4SMCore.InSAR4SMExecution.Processing.InSAR4SMScientificPipeline;
import InSAR4SMCore.InSAR4SMExecution.Processing.InSAR4SMScientificPipeline.BatchExecution;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMAOISchedulingService.Selection;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMAOISchedulingService.RetainedBatchException;
import com.github.dockerjava.api.DockerClient;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import InSAR4SMCore.InSAR4SMExecution.Acquisition.InSAR4SMPredictiveAcquisitionManager;
import InSAR4SMCore.InSAR4SMExecution.Resources.InSAR4SMResourceManager;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMExecutionRepository.ProgressUpdate;

import static InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMExecutionStatus.*;

@Service
public class InSAR4SMExecutionService {
    private static final Logger LOGGER = LoggerFactory.getLogger(InSAR4SMExecutionService.class);
    private static final ZoneId EXECUTION_TIME_ZONE = ZoneId.of("Europe/Athens");

    /** Contract implemented by the authenticated scientific pipeline.
     * COMPLETED must mean validated results have been durably persisted.
     * The implementation owns provider authentication, retries, dry search,
     * exact input manifests, dataset reuse and result validation.
     * It must use unique container execution IDs, report stage transitions,
     * observe cancellation and stop its containers before returning.
     */
    public interface ScientificPipeline {
        boolean isReady();
        default boolean canResumeInterrupted(UUID jobId) { return false; }
        PipelineOutcome execute(PipelineContext context) throws Exception;
        default void cancel(UUID jobId) { }
    }
    public record PipelineContext(UUID jobId, long aoiId, String aoiCode,
                                  LocalDate targetDate, InSAR4SMExecutionConfiguration configuration,
                                  String imageId, UUID authenticationSessionId,
                                  BooleanSupplier cancellationRequested, StageReporter reporter,
                                  Consumer<ProgressUpdate> progressReporter) {
        public PipelineContext(UUID jobId, long aoiId, String aoiCode,
                               LocalDate targetDate, InSAR4SMExecutionConfiguration configuration,
                               String imageId, UUID authenticationSessionId,
                               BooleanSupplier cancellationRequested, StageReporter reporter) {
            this(jobId, aoiId, aoiCode, targetDate, configuration, imageId,
                    authenticationSessionId, cancellationRequested, reporter, progress -> {});
        }
    }
    @FunctionalInterface public interface StageReporter { void report(Stage stage); }
    public enum PipelineOutcome { COMPLETED, INSUFFICIENT_DATA, FAILED, CANCELLED, CREDENTIALS_REQUIRED }

    private final InSAR4SMExecutionRepository repository;
    private final InSAR4SMExecutionConfigurationValidator validator;
    private final InSAR4SMAuthenticationService authentication;
    private final InSAR4SMContainerService containers;
    private final DashboardJobs dashboard;
    private final DashboardStore store;
    private final AOIRepository aois;
    private final SoilGridsDataService soilGrids;
    private final ObjectProvider<ScientificPipeline> pipelineProvider;
    private final InSAR4SMAOISchedulingService scheduling;
    private final DockerClient dockerClient;
    private final InSAR4SMResourceManager resources;
    private final InSAR4SMParallelExecutionManager parallel;
    private final InSAR4SMPredictiveAcquisitionManager predictive;
    private final long emergencyReserveBytes;
    private final JdbcTemplate managementDb;
    private final TransactionTemplate managementTransaction;
    private final ExecutorService worker = Executors.newSingleThreadExecutor(r -> new Thread(r,"insar4sm-job-worker"));
    // One authentication session per logical job, not per AOI, batch or retry.
    // Keep it through pause/credential interruption; terminal paths close it.
    private final Map<UUID,UUID> sessions = new HashMap<>();
    private UUID activeJob;
    private UUID retainedJob;
    private boolean shuttingDown;
    private boolean authenticationPreflight;
    private UUID preflightJob;

    public InSAR4SMExecutionService(InSAR4SMExecutionRepository repository,
                                    InSAR4SMExecutionConfigurationValidator validator, InSAR4SMAuthenticationService authentication,
                                    InSAR4SMContainerService containers, DashboardJobs dashboard, DashboardStore store,
                                    AOIRepository aois, SoilGridsDataService soilGrids, ObjectProvider<ScientificPipeline> pipelineProvider, InSAR4SMAOISchedulingService scheduling,
                                    @Qualifier("inSAR4SMImagePullClient") DockerClient dockerClient,
                                    JdbcTemplate managementDb, PlatformTransactionManager transactionManager,
                                    InSAR4SMResourceManager resources,
                                    InSAR4SMParallelExecutionManager parallel,
                                    InSAR4SMPredictiveAcquisitionManager predictive,
                                    @Value("${insar4sm.storage.emergency-reserve-bytes:67108864}") long emergencyReserveBytes) {
        this.resources=Objects.requireNonNull(resources);
        this.parallel=Objects.requireNonNull(parallel);
        this.predictive=Objects.requireNonNull(predictive);
        this.emergencyReserveBytes=emergencyReserveBytes;
        this.repository=repository; this.validator=validator; this.authentication=authentication;
        this.containers=containers; this.dashboard=dashboard; this.store=store; this.aois=aois;
        this.soilGrids=soilGrids; this.pipelineProvider=pipelineProvider; this.scheduling=scheduling;
        this.dockerClient=Objects.requireNonNull(dockerClient);
        this.managementDb=Objects.requireNonNull(managementDb);
        this.managementTransaction=new TransactionTemplate(Objects.requireNonNull(transactionManager));
    }
    @PostConstruct public void recover() { repository.recoverInterrupted(); }
    public synchronized Map<String,Object> availability() {
        Map<String,Object> a = new LinkedHashMap<>(dashboard.getAvailability());
        ScientificPipeline p=pipelineProvider.getIfAvailable();
        a.put("scientificPipelineReady",p!=null && p.isReady());
        a.put("executionRunning",activeJob!=null);
        a.put("authenticationPreflightRunning",authenticationPreflight);
        a.put("dockerAvailable",containers.isDockerAvailable());
        a.put("imageAvailable",containers.isImageAvailable());
        a.put("sharedVolumeAvailable",containers.isSharedVolumeAvailable());
        var storage = containers.storageBlockReason();
        a.put("storageAvailable", storage.isEmpty());
        a.put("storageBlockReason", storage.orElse(null));
        a.put("storageInterruptionReason", containers.storageInterruptionReason().orElse(null));
        a.put("scientificContainersIdle",scientificContainersIdle());
        a.put("executionRetained",retainedJob!=null);
        return a;
    }
    private ScientificPipeline requireReady() {
        if(shuttingDown || activeJob!=null || authenticationPreflight) throw new IllegalStateException("Another execution is active or management is shutting down.");
        Map<String,Object> a=dashboard.getAvailability();
        for(String key:List.of("giscoAvailable","osmAvailable","gridAvailable","administrativeAvailable"))
            if(!Boolean.TRUE.equals(a.get(key))) throw new IllegalStateException("Geographic initialization is incomplete.");
        for(String key:List.of("giscoRunning","osmRunning","gridRunning","administrativeRunning","aoiRunning","soilgridsRunning"))
            if(Boolean.TRUE.equals(a.get(key))) throw new IllegalStateException("A geographic or acquisition job is active.");
        ScientificPipeline p=pipelineProvider.getIfAvailable();
        if(!(p instanceof InSAR4SMScientificPipeline) || !p.isReady()) throw new IllegalStateException("Scientific pipeline integration is not ready.");
        if(!containers.isDockerAvailable() || !containers.isImageAvailable() || !containers.isSharedVolumeAvailable())
            throw new IllegalStateException("Docker, image or shared volume unavailable.");
        requireNoScientificContainers();
        // Check live space, not the previous run's latched interruption.
        containers.storageBlockReason().ifPresent(reason -> {
            throw new IllegalStateException(reason);
        });
        return p;
    }

    private void requireResourceAdmission(InSAR4SMExecutionConfiguration config) {
        resources.requireStart(config.getParallelWorkers(), Math.max(1L, emergencyReserveBytes));
    }

    private Optional<String> storagePauseReason() {
        return containers.storageInterruptionReason().or(containers::storageBlockReason);
    }

    private static final class StoragePauseException extends IllegalStateException {
        private StoragePauseException(String reason) {
            super(reason);
        }
    }

    private void requireExecutionStorage() {
        storagePauseReason().ifPresent(reason -> {
            throw new StoragePauseException(reason);
        });
    }

    private void verifyBeforeExecution(UUID session, String sensor, String imageId) {
        try {
            authentication.verifyBeforeExecution(session, sensor, imageId);
        } catch (RuntimeException exception) {
            var reason = storagePauseReason();
            if (reason.isPresent()) {
                throw new IllegalStateException(reason.get(), exception);
            }
            throw exception;
        }
    }

    /** Check Docker itself, not just the current Java process's active map. */
    private boolean scientificContainersIdle() {
        try {
            return containers.getActiveExecutionCount() == 0
                    && dockerClient.listContainersCmd().withShowAll(false)
                    .withLabelFilter(Map.of("insar4sm.role", "execution"))
                    .exec().isEmpty();
        } catch (RuntimeException exception) {
            return false;
        }
    }

    private void requireNoScientificContainers() {
        if (!scientificContainersIdle()) {
            throw new IllegalStateException("Scientific containers are still active or Docker state cannot be verified.");
        }
    }

    /** Management must not remove a job from underneath its worker or preflight. */
    public synchronized boolean isJobActive(UUID id) {
        return id != null && (id.equals(activeJob) || id.equals(preflightJob));
    }

    public synchronized boolean isJobReserved(UUID id) {
        return isJobActive(id) || (id != null && id.equals(retainedJob));
    }

    private void requireSession(UUID session) {
        if(session==null || !authentication.sessionExists(session) || !authentication.hasCredentials(session))
            throw new IllegalArgumentException("An authentication session with credentials is required.");
        if(sessions.containsValue(session)) throw new IllegalStateException("Authentication session already assigned to a job.");
    }
    private static String sensor(InSAR4SMExecutionConfiguration configuration) {
        if (configuration.getSatelliteMission() != InSAR4SMExecutionConfiguration.SatelliteMission.NISAR)
            throw new IllegalArgumentException("Only NISAR is supported.");
        return "NISAR";
    }

    public InSAR4SMExecutionJob start(InSAR4SMExecutionRequest request) {
        Objects.requireNonNull(request,"Execution request is required.");
        var copy=request.copy();
        copy.validateOrThrow();
        validator.validateOrThrow(copy.getConfiguration());
        UUID session=copy.getAuthenticationSessionId();
        String sensor=sensor(copy.getConfiguration());
        final String imageId;
        synchronized(this) {
            requireReady();
            if (retainedJob != null) throw new IllegalStateException("Resume or cancel the retained job first.");
            requireSession(session);
            requireResourceAdmission(copy.getConfiguration());
            imageId=requiredImageId(containers.resolveImageId());
            containers.resetStorageInterruption();
            authenticationPreflight=true;
        }
        boolean ownsPreflight=true;
        try {
            // No job, AOI preparation or scientific download before provider verification.
            verifyBeforeExecution(session,sensor,imageId);
            synchronized(this) {
                authenticationPreflight=false;
                preflightJob=null;
                ownsPreflight=false;
                ScientificPipeline p=requireReady();
                requireExecutionStorage();
                if (retainedJob != null) throw new IllegalStateException("Resume or cancel the retained job first.");
                requireSession(session);
                if(!authentication.isVerifiedFor(session,sensor,imageId))
                    throw new IllegalStateException("Credentials changed; authentication must be repeated.");
                requireResourceAdmission(copy.getConfiguration());
                UUID id=UUID.randomUUID();
                repository.create(id,copy.getExecutionScope(),copy.getConfiguration(),imageId,copy.getAoiIds());
                sessions.put(id,session);
                launch(id,p);
                return get(id);
            }
        } finally {
            synchronized(this) {
                if(ownsPreflight) {
                    authenticationPreflight=false;
                    preflightJob=null;
                }
            }
        }
    }

    public InSAR4SMExecutionJob runAgain(UUID id, UUID authenticationSessionId, int workers, String jobName) {
        var original = get(id);
        if (!original.isRerunnable()) throw new IllegalStateException("Job cannot be run again.");
        var config = original.configuration();
        config.setParallelWorkers(workers);
        config.setJobName(jobName);
        List<Long> selected = new ArrayList<>();
        long cursor = 0;
        while (true) {
            var page = repository.aois(id, cursor, 1000);
            if (page.isEmpty()) break;
            for (var aoi : page) selected.add(aoi.aoiId());
            cursor = page.getLast().sequenceNumber();
        }
        if (selected.size() != original.totalAois())
            throw new IllegalStateException("Original AOI selection is incomplete.");
        return start(new InSAR4SMExecutionRequest(authenticationSessionId, original.scope(), selected, config));
    }

    public InSAR4SMExecutionJob get(UUID id) { return repository.find(id).orElseThrow(()->new NoSuchElementException("Execution job not found.")); }
    public List<InSAR4SMExecutionJob> list(int limit) { return repository.list(Math.max(1,Math.min(limit,100))); }
    public List<InSAR4SMAOIExecution> aois(UUID id,long after,int limit) { get(id); return repository.aois(id,Math.max(0,after),Math.max(1,Math.min(limit,1000))); }
    public List<Map<String,Object>> history(UUID id,long aoi,long after,int limit) { get(id); return repository.history(id,aoi,Math.max(0,after),Math.max(1,Math.min(limit,1000))); }
    public Optional<ProgressUpdate> currentProgress(UUID id, long aoiId) {
        requireAoi(id, aoiId);
        return repository.getCurrentProgress(id, aoiId);
    }
    public List<Map<String,Object>> progressHistory(UUID id, long aoiId, long after, int limit) {
        requireAoi(id, aoiId);
        return repository.progressHistory(id, aoiId, Math.max(0,after), Math.max(1,Math.min(limit,1000)));
    }
    public Optional<InSAR4SMAOIExecution> runningAoi(UUID id) {
        get(id);
        return repository.findRunningAoi(id);
    }
    private void requireAoi(UUID id, long aoiId) {
        repository.findAoi(id,aoiId).orElseThrow(() -> new NoSuchElementException("AOI execution not found."));
    }
    private void publishProgress(UUID id, long aoiId, ProgressUpdate progress) {
        // Never persist free-form provider messages. Numeric fields originate from the parser.
        // The pipeline emits a fixed-format, credential-free reconnect warning.
        // Preserve only that exact vocabulary so Inspect can show the retry and delay.
        String safeMessage = safeReconnectMessage(progress);
        ProgressUpdate safe = new ProgressUpdate(progress.stage(), progress.eventStatus(),
                progress.trackId(), progress.progressPercent(), progress.downloadedBytes(),
                progress.totalBytes(), progress.downloadSpeedBytesPerSecond(),
                progress.elapsedSeconds(), safeMessage, progress.recordedAt());
        repository.updateProgress(id,aoiId,safe);
        if (Set.of("STARTED","COMPLETED","REUSED","FAILED","CANCELLED",
                "INSUFFICIENT_DATA","CREDENTIALS_REQUIRED","AUTHENTICATION_FAILED","NO_DATA","WARNING").contains(safe.eventStatus())) {
            repository.recordProgressEvent(id,aoiId,safe);
        }
    }
    private static String safeReconnectMessage(ProgressUpdate progress) {
        if (!"authentication-retry".equals(progress.stage())
                || !"WARNING".equals(progress.eventStatus())
                || progress.message() == null) {
            return null;
        }
        String message = progress.message();
        return message.matches(
                "(?:NASA|COPERNICUS) reconnect attempt "
                        + "(?:2/5 in 30|3/5 in 60|4/5 in 120|5/5 in 180) seconds "
                        + "\\((?:CONNECTION_ERROR|TIMEOUT|RATE_LIMITED|PROVIDER_UNAVAILABLE|UNCONFIRMED)\\)\\.")
                ? message : null;
    }
    public synchronized InSAR4SMExecutionJob pause(UUID id) {
        if(id == null || !id.equals(activeJob) || get(id).status()!=RUNNING) throw new IllegalStateException("Job is not running.");
        repository.jobStatus(id,PAUSE_REQUESTED,"Pause after current AOI"); return get(id);
    }
    private static String requiredImageId(String imageId) {
        if (imageId == null || imageId.isBlank()) {
            throw new IllegalStateException("Pinned scientific image is unavailable.");
        }
        return imageId;
    }

    private String selectImage(InSAR4SMExecutionJob job, boolean useLatestImage) {
        try {
            String requested = requiredImageId(useLatestImage ? containers.resolveImageId() : job.imageId());
            return requiredImageId(dockerClient.inspectImageCmd(requested).exec().getId());
        } catch (RuntimeException exception) {
            throw new IllegalStateException("Pinned image is unavailable. Select the current image to resume or retry.", exception);
        }
    }

    private void requireRestartable(InSAR4SMExecutionJob job, boolean retry) {
        if (retry) {
            if (!Set.of(FAILED, PARTIALLY_COMPLETED).contains(job.status()) || job.failedAois() <= 0) {
                throw new IllegalStateException("Job has no failed AOIs eligible for retry.");
            }
        } else if (!Set.of(PAUSED, CREDENTIALS_REQUIRED, INTERRUPTED).contains(job.status())) {
            throw new IllegalStateException("Job cannot be resumed.");
        }

        // The scheduler restores/validates its durable checkpoint on next().
        // The old pipeline's canResumeInterrupted() returns false unconditionally.
        // Instead, verify that the previous worker and Docker containers are gone.
        requireNoScientificContainers();
        if (retainedJob != null && !retainedJob.equals(job.id())) {
            throw new IllegalStateException("Resume or cancel the other retained job first.");
        }
    }

    /** Normal pause/resume uses the original pinned image by default. */
    public InSAR4SMExecutionJob resume(UUID id, UUID replacementSession) {
        return resume(id, replacementSession, false);
    }

    public InSAR4SMExecutionJob resume(UUID id, UUID replacementSession, boolean useLatestImage) {
        return restart(id, replacementSession, false, useLatestImage);
    }

    /** A retry normally uses the current image, e.g. after a Python fix. */
    public InSAR4SMExecutionJob retry(UUID id, UUID replacementSession) {
        return retry(id, replacementSession, true);
    }

    public InSAR4SMExecutionJob retry(UUID id, UUID replacementSession, boolean useLatestImage) {
        return restart(id, replacementSession, true, useLatestImage);
    }

    private InSAR4SMExecutionJob restart(UUID id, UUID replacementSession,
                                         boolean retry, boolean useLatestImage) {
        Objects.requireNonNull(id, "Job ID is required.");
        final UUID old;
        final UUID session;
        final String imageId;
        final String sensor;
        final InSAR4SMExecutionJob snapshot;

        synchronized (this) {
            requireReady();
            snapshot = get(id);
            requireRestartable(snapshot, retry);
            requireResourceAdmission(snapshot.configuration());
            old = sessions.get(id);
            session = replacementSession == null ? old : replacementSession;
            requireResumeSession(session, old);
            imageId = selectImage(snapshot, useLatestImage);
            sensor = sensor(snapshot.configuration());
            containers.resetStorageInterruption();
            authenticationPreflight = true;
            preflightJob = id;
        }

        boolean ownsPreflight = true;
        try {
            // No requeue, image change or acquisition until provider verification succeeds.
            verifyBeforeExecution(session, sensor, imageId);
            synchronized (this) {
                authenticationPreflight = false;
                preflightJob = null;
                ownsPreflight = false;
                ScientificPipeline pipeline = requireReady();
                requireExecutionStorage();
                var current = get(id);
                requireRestartable(current, retry);
                if (current.status() != snapshot.status()
                        || !Objects.equals(current.imageId(), snapshot.imageId())
                        || !Objects.equals(old, sessions.get(id))) {
                    throw new IllegalStateException("Job changed during authentication. Please try again.");
                }
                requireResumeSession(session, old);
                if (!authentication.isVerifiedFor(session, sensor, imageId)) {
                    throw new IllegalStateException("Credentials changed; authentication must be repeated.");
                }

                requireResourceAdmission(current.configuration());
                prepareRestart(current, retry, imageId);
                sessions.put(id, session);
                if (old != null && !old.equals(session)) authentication.closeSession(old);

                launch(id, pipeline);
                return get(id);
            }
        } finally {
            synchronized (this) {
                if (ownsPreflight) {
                    authenticationPreflight = false;
                    preflightJob = null;
                }
            }
        }
    }

    /**
     * Requeue only failed AOIs, and keep the selected immutable image ID in
     * the existing management job row. Use the same management transaction
     * manager as the execution repository; never touch the results database.
     */
    private void prepareRestart(InSAR4SMExecutionJob job, boolean retry, String imageId) {
        managementTransaction.executeWithoutResult(transaction -> {
            if (retry && repository.requeueFailedAois(job.id()) <= 0) {
                throw new IllegalStateException("No failed AOIs were requeued.");
            }

            // The repository exposes requeueFailedAois but has no image-pin update.
            // Keep this small, guarded write in the same management transaction.
            String expectedStatus = retry ? QUEUED.name() : job.status().name();
            int updated = managementDb.update("""
                    UPDATE execution_jobs
                    SET image_id=?,updated_at=now()
                    WHERE id=? AND image_id=? AND status=?
                    """, imageId, job.id(), job.imageId(), expectedStatus);
            if (updated != 1) {
                throw new IllegalStateException("Could not pin the image for this execution.");
            }
        });
    }

    private void requireResumeSession(UUID session, UUID old) {
        if (session == null || !Objects.equals(session, old)) {
            requireSession(session);
        } else if (!authentication.sessionExists(session) || !authentication.hasCredentials(session)) {
            throw new IllegalArgumentException("An authentication session with credentials is required.");
        }
    }

    public InSAR4SMExecutionJob cancel(UUID id) {
        ScientificPipeline pipeline = null;
        synchronized (this) {
            var job = get(id);
            if (job.status().isTerminal()) return job;
            if (id.equals(preflightJob)) {
                throw new IllegalStateException("Authentication preflight is active for this job.");
            }

            if (id.equals(activeJob)) {
                repository.jobStatus(id, CANCEL_REQUESTED, "Cancellation requested");
                pipeline = pipelineProvider.getIfAvailable();
            } else {
                if (repository.findRunningAoi(id).isPresent()) {
                    throw new IllegalStateException("Reconcile interrupted AOI execution before cancellation.");
                }
                if (job.status() == INTERRUPTED || job.status() == CANCEL_REQUESTED) {
                    requireNoScientificContainers();
                }

                // Cancellation is not consent to delete acquisition files.
                // Keep the batch/checkpoint and the already committed results.
                repository.cancelRemaining(id);
                releaseJob(id);
                closeSession(id);
            }
        }

        // Container cancellation must not hold the lifecycle monitor.
        if (pipeline != null) pipeline.cancel(id);
        return get(id);
    }

    private synchronized void launch(UUID id, ScientificPipeline pipeline) {
        repository.jobStatus(id, RUNNING, "Execution started");
        activeJob = id;
        retainedJob = id;
        try {
            worker.submit(() -> run(id, pipeline));
        } catch (RejectedExecutionException exception) {
            activeJob = null;
            repository.jobStatus(id, INTERRUPTED, "Worker unavailable; data retained");
            throw exception;
        }
    }

    private synchronized boolean cancelled(UUID id) {
        return shuttingDown || Thread.currentThread().isInterrupted()
                || get(id).status() == CANCEL_REQUESTED;
    }

    /** Used between AOIs and during the scheduler's interval, not within a science run. */
    private synchronized boolean stopBeforeNext(UUID id, AtomicReference<String> storageStop) {
        if (cancelled(id) || get(id).status() == PAUSE_REQUESTED) return true;
        var storage = storagePauseReason();
        storage.ifPresent(storageStop::set);
        return storage.isPresent();
    }

    private synchronized void closeSession(UUID id) {
        UUID session = sessions.remove(id);
        if (session != null) authentication.closeSession(session);
    }

    private synchronized void releaseJob(UUID id) {
        if (id.equals(retainedJob)) retainedJob = null;
    }

    private static LocalDate jobTargetDate(InSAR4SMExecutionJob job) {
        var config = job.configuration();
        if (config.getTargetDateMode() == InSAR4SMExecutionConfiguration.TargetDateMode.CURRENT_DATE) {
            // Keep one logical job date across midnight, retries and restarts.
            return job.createdAt().atZone(EXECUTION_TIME_ZONE).toLocalDate();
        }
        return config.resolveTargetDate();
    }

    /**
     * Must be called under the lifecycle monitor at an AOI boundary.
     * Returning true means the worker must stop without beginning another AOI.
     */
    private boolean stopAtBoundary(UUID id, String schedulingStorageStop) {
        if (shuttingDown) {
            repository.jobStatus(id, INTERRUPTED, "Management stopping; data retained");
            return true;
        }
        var status = get(id).status();
        if (status == CANCEL_REQUESTED) {
            cancelFinishedJob(id);
            return true;
        }
        if (Thread.currentThread().isInterrupted()) {
            repository.jobStatus(id, INTERRUPTED, "Worker interrupted; data retained");
            return true;
        }
        var storage = Optional.ofNullable(schedulingStorageStop).or(this::storagePauseReason);
        if (storage.isPresent()) {
            pauseForStorage(id, storage.get());
            return true;
        }
        if (status == PAUSE_REQUESTED) {
            requireNoScientificContainers();
            repository.jobStatus(id, PAUSED, "Paused between AOIs; data retained");
            return true;
        }
        return false;
    }

    /** Hold the retained job reservation and its authentication session for Resume. */
    private void pauseForStorage(UUID id, String reason) {
        requireNoScientificContainers();
        repository.jobStatus(id, PAUSED, reason + " Data retained; resume after freeing space.");
    }

    private record WorkerResult(BatchExecution execution, String storageStop) {}

    private WorkerResult executeSelection(UUID id, InSAR4SMExecutionJob job,
                                          InSAR4SMScientificPipeline scientific, Selection selection, UUID session) {
        var aoi = selection.aoi();
        var target = selection.batch().getTargetDate();
        BatchExecution execution;
        String preparationStorageStop = null;
        try {
            if (cancelled(id)) {
                execution = new BatchExecution(PipelineOutcome.CANCELLED, selection.inputs());
            } else if (session == null || !authentication.sessionExists(session)
                    || !authentication.hasCredentials(session)) {
                execution = new BatchExecution(PipelineOutcome.CREDENTIALS_REQUIRED, selection.inputs());
            } else {
                requireExecutionStorage();
                repository.stage(id, aoi.aoiId(), RUNNING, Stage.AOI_PREPARATION, target, null);
                store.prepare(aoi.aoiId());
                if (cancelled(id)) throw new InterruptedException("Cancelled");
                requireExecutionStorage();
                repository.stage(id, aoi.aoiId(), RUNNING, Stage.SOILGRIDS, target, null);
                var entity = aois.findById(aoi.aoiId()).orElseThrow();
                soilGrids.acquireData(entity);
                if (!store.refreshSoilGridsStatus(entity)) {
                    throw new IllegalStateException("SoilGrids validation failed.");
                }
                if (cancelled(id)) throw new InterruptedException("Cancelled");
                requireExecutionStorage();

                var context = new PipelineContext(id, aoi.aoiId(), aoi.aoiCode(), target,
                        job.configuration(), job.imageId(), session,
                        () -> cancelled(id),
                        stage -> repository.stage(id, aoi.aoiId(), RUNNING, stage, target, null),
                        progress -> publishProgress(id, aoi.aoiId(), progress));
                execution = selection.seed()
                        ? scientific.executeSeed(context, selection.batch(), selection.batchAoiFile())
                        : scientific.executeLocalReserved(context, selection.batch(), selection.inputs());
            }
        } catch (StoragePauseException exception) {
            preparationStorageStop = exception.getMessage();
            execution = new BatchExecution(PipelineOutcome.FAILED, selection.inputs());
        } catch (InterruptedException exception) {
            if (!cancelled(id)) Thread.currentThread().interrupt();
            execution = new BatchExecution(PipelineOutcome.CANCELLED, selection.inputs());
        } catch (Exception exception) {
            LOGGER.warn("AOI {} failed before pipeline outcome: {}", aoi.aoiCode(),
                    exception.getClass().getSimpleName());
            execution = new BatchExecution(cancelled(id) ? PipelineOutcome.CANCELLED
                    : PipelineOutcome.FAILED, selection.inputs());
        }

        return new WorkerResult(execution, preparationStorageStop);
    }

    private WorkerResult preparePredictive(UUID id, InSAR4SMExecutionJob job,
                                           InSAR4SMScientificPipeline scientific, Selection selection, UUID session,
                                           BooleanSupplier stop) {
        var aoi = selection.aoi();
        var target = selection.batch().getTargetDate();
        try {
            if (stop.getAsBoolean()) throw new InterruptedException();
            requireExecutionStorage();
            store.prepare(aoi.aoiId());
            var entity = aois.findById(aoi.aoiId()).orElseThrow();
            soilGrids.acquireData(entity);
            if (!store.refreshSoilGridsStatus(entity)) throw new IllegalStateException("SoilGrids validation failed");
            if (stop.getAsBoolean()) throw new InterruptedException();
            var context = new PipelineContext(id, aoi.aoiId(), aoi.aoiCode(), target,
                    job.configuration(), job.imageId(), session, stop, stage -> {}, progress -> {});
            var prepared = scientific.prepareSeed(context, selection.batch(), selection.batchAoiFile());
            return new WorkerResult(new BatchExecution(prepared.outcome(), prepared.inputs()), null);
        } catch (Exception ex) {
            return new WorkerResult(new BatchExecution(stop.getAsBoolean() ? PipelineOutcome.CANCELLED
                    : PipelineOutcome.FAILED, null), storagePauseReason().orElse(null));
        }
    }

    private void drainPredictive(UUID id, Selection selection, AtomicReference<WorkerResult> result) {
        if (selection == null) return;
        UUID batchId = selection.batch().getBatchId();
        boolean interrupted = false;
        try {
            for (;;) {
                try { predictive.await(id, batchId); break; }
                catch (InterruptedException ex) { interrupted = true; predictive.requestStop(id); }
                catch (ExecutionException ex) { break; }
            }
            var value = result.get();
            scheduling.recordPredictivePreparation(selection, value == null
                    ? new BatchExecution(PipelineOutcome.FAILED, null) : value.execution());
        } finally {
            predictive.acknowledge(id, batchId);
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    private void run(UUID id, ScientificPipeline pipeline) {
        List<Selection> group = List.of();
        try {
            var scientific = (InSAR4SMScientificPipeline) pipeline;
            while (true) {
                synchronized (this) { if (stopAtBoundary(id, null)) return; }
                var job = get(id);
                var storageStop = new AtomicReference<String>();
                int workers = job.configuration().getParallelWorkers();
                group = scheduling.nextGroup(id, jobTargetDate(job), workers,
                        () -> stopBeforeNext(id, storageStop));
                if (group.isEmpty()) {
                    synchronized (this) {
                        if (!stopAtBoundary(id, storageStop.get())) finish(id);
                    }
                    return;
                }
                final UUID session;
                synchronized (this) { session = sessions.get(id); }
                Map<Long, Selection> selected = new LinkedHashMap<>();
                for (var selection : group) selected.put(selection.aoi().aoiId(), selection);
                Selection next = null;
                var preparedResult = new AtomicReference<WorkerResult>();
                if (InSAR4SMBatchReadinessService.canPreparePredictively(group) && !stopBeforeNext(id, storageStop)) {
                    next = scheduling.reservePredictive(id).orElse(null);
                    if (next != null) {
                        final Selection reserved = next;
                        if (!predictive.start(id, group.get(0).batch().getBatchId(),
                                reserved.batch().getBatchId(), stop -> {
                                    var value = preparePredictive(id, job, scientific, reserved, session,
                                            () -> stop.getAsBoolean() || stopBeforeNext(id, storageStop));
                                    preparedResult.set(value);
                                    if (value.execution().outcome() != PipelineOutcome.COMPLETED)
                                        throw new IllegalStateException("Predictive preparation incomplete");
                                    return new InSAR4SMPredictiveAcquisitionManager.PreparedBatch(
                                            reserved.batch(), value.execution().inputs());
                                })) {
                            scheduling.recordPredictivePreparation(reserved, new BatchExecution(PipelineOutcome.FAILED, null));
                            next = null;
                        }
                    }
                }
                InSAR4SMParallelExecutionManager.BatchOutcome<WorkerResult> results;
                try {
                    results = parallel.executeBatch(id, workers,
                            group.stream().map(Selection::aoi).toList(),
                            () -> !stopBeforeNext(id, storageStop), aoi -> {
                                var selection = selected.get(aoi.aoiId());
                                if (!selection.seed() && !selection.batch().tryAcquireAoi(aoi.aoiId()))
                                    throw new IllegalStateException("AOI lease unavailable");
                                return executeSelection(id, job, scientific, selection, session);
                            });
                } finally {
                    if (stopBeforeNext(id, storageStop)) predictive.requestStop(id);
                    drainPredictive(id, next, preparedResult);
                }
                boolean failed = false, credentials = false, interrupted = false;
                try {
                    for (var result : results.completed()) {
                        var selection = selected.get(result.aoi().aoiId());
                        var aoi = selection.aoi();
                        var target = selection.batch().getTargetDate();
                        var value = result.succeeded() ? result.result() : new WorkerResult(
                                new BatchExecution(PipelineOutcome.FAILED, selection.inputs()), null);
                        var execution = value.execution();
                        var outcome = execution.outcome();
                        if (value.storageStop() != null) storageStop.set(value.storageStop());
                        if (outcome != PipelineOutcome.COMPLETED) {
                            storagePauseReason().ifPresent(storageStop::set);
                            if (cancelled(id) || storageStop.get() != null) outcome = PipelineOutcome.CANCELLED;
                        }
                        if (outcome == PipelineOutcome.COMPLETED && (!selection.batch().isProcessed(aoi.aoiId())
                                || !selection.batch().isReady() || execution.inputs() == null))
                            throw new IllegalStateException("Unconfirmed completion");
                        var latest = repository.findAoi(id, aoi.aoiId()).orElseThrow();
                        switch (outcome) {
                            case CANCELLED -> {
                                interrupted = true;
                                if (!latest.status().isTerminal()) repository.stage(id, aoi.aoiId(), INTERRUPTED,
                                        latest.stage(), target, "Interrupted; data retained");
                            }
                            case CREDENTIALS_REQUIRED -> {
                                credentials = true;
                                repository.stage(id, aoi.aoiId(), CREDENTIALS_REQUIRED, Stage.AUTHENTICATION,
                                        target, "Updated credentials required");
                            }
                            default -> {
                                if (scheduling.shouldDefer(selection, outcome))
                                    repository.stage(id, aoi.aoiId(), QUEUED, Stage.QUEUED, target, "Deferred to a later batch");
                                else {
                                    var status = InSAR4SMExecutionStatus.valueOf(outcome.name());
                                    repository.stage(id, aoi.aoiId(), status, Stage.FINISHED, target, status.name());
                                }
                                failed |= outcome == PipelineOutcome.FAILED;
                            }
                        }
                        scheduling.recordOutcome(selection, new BatchExecution(outcome, execution.inputs()));
                    }
                    scheduling.releaseUnstartedSelections(results.notStarted().stream()
                            .map(aoi -> selected.get(aoi.aoiId())).toList());
                } finally {
                    for (var selection : group) if (!selection.seed())
                        selection.batch().releaseAoi(selection.aoi().aoiId());
                }
                group = List.of();
                synchronized (this) {
                    requireNoScientificContainers();
                    if (stopAtBoundary(id, storageStop.get())) return;
                    if (failed) { failRetainedJob(id, "AOI failed; batch retained for retry"); return; }
                    if (credentials) { repository.jobStatus(id, CREDENTIALS_REQUIRED, "Updated credentials required; data retained"); return; }
                    if (interrupted) { repository.jobStatus(id, INTERRUPTED, "Interrupted; data retained"); return; }
                }
            }
        } catch (Exception exception) {
            for (var selection : group) {
                if (!selection.seed()) selection.batch().releaseAoi(selection.aoi().aoiId());
                var latest = repository.findAoi(id, selection.aoi().aoiId()).orElse(null);
                if (latest != null && latest.status() == RUNNING)
                    repository.stage(id, latest.aoiId(), INTERRUPTED, latest.stage(), latest.targetDate(), "Data retained");
            }
            LOGGER.warn("Execution job {} stopped: {}", id, exception.getClass().getSimpleName());
            repository.jobStatus(id, INTERRUPTED, "Worker interrupted; data retained");
        } finally {
            synchronized (this) { if (id.equals(activeJob)) activeJob = null; }
        }
    }

    private synchronized void stopCurrent(UUID id, InSAR4SMAOIExecution aoi, LocalDate target) {
        boolean interrupted = shuttingDown || get(id).status() != CANCEL_REQUESTED;
        var latest = repository.findAoi(id, aoi.aoiId()).orElseThrow();
        if (!latest.status().isTerminal()) {
            repository.stage(id, aoi.aoiId(), interrupted ? INTERRUPTED : CANCELLED,
                    interrupted ? latest.stage() : Stage.FINISHED, target,
                    interrupted ? "Interrupted; data retained" : "Cancelled; data retained");
        }
        if (interrupted) {
            repository.jobStatus(id, INTERRUPTED, "Interrupted; data retained");
        } else {
            cancelFinishedJob(id);
        }
    }

    private synchronized void cancelFinishedJob(UUID id) {
        requireNoScientificContainers();
        // User cancellation changes execution status only. Batch deletion belongs
        // to an explicitly confirmed management action, not the cancel operation.
        repository.cancelRemaining(id);
        releaseJob(id);
        closeSession(id);
    }

    private synchronized void failRetainedJob(UUID id, String message) {
        var job = get(id);
        repository.jobStatus(id, job.completedAois() > 0 ? PARTIALLY_COMPLETED : FAILED, message);
        // Release the worker reservation, not the batch or its files.
        releaseJob(id);
        closeSession(id);
    }

    private synchronized void finish(UUID id) {
        requireNoScientificContainers();
        if (repository.next(id).isPresent() || repository.findRunningAoi(id).isPresent()) {
            throw new IllegalStateException("Job still contains unfinished AOIs.");
        }
        var job = get(id);
        if (job.processedAois() != job.totalAois()) {
            throw new IllegalStateException("Job AOI status requires reconciliation.");
        }

        // The scheduler has exhausted eligible work and may close only a
        // confirmed successful batch. An insufficient seed remains retained.
        scheduling.finishJob(id);
        InSAR4SMExecutionStatus result = job.completedAois() == job.totalAois() ? COMPLETED
                : job.completedAois() > 0 ? PARTIALLY_COMPLETED
                : job.insufficientAois() == job.totalAois() ? INSUFFICIENT_DATA : FAILED;
        repository.jobStatus(id, result, result.name());
        releaseJob(id);
        closeSession(id);
    }

    @PreDestroy
    public void shutdown() {
        UUID id;
        synchronized (this) {
            shuttingDown = true;
            id = activeJob;
        }
        try {
            if (id != null) {
                ScientificPipeline pipeline = pipelineProvider.getIfAvailable();
                if (pipeline != null) pipeline.cancel(id);
            }
        } finally {
            worker.shutdown();
        }
        try {
            worker.awaitTermination(65, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
        synchronized (this) {
            if (worker.isTerminated()) for (UUID job : List.copyOf(sessions.keySet())) closeSession(job);
        }
    }
}
