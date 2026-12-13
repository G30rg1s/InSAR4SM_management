package InSAR4SMCore.InSAR4SMExecution.Jobs;

import InSAR4SMCore.InSAR4SMExecution.Authentication.InSAR4SMAuthenticationService;
import InSAR4SMCore.InSAR4SMExecution.Configuration.*;
import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMContainerService;
import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.AOIRepository;
import InSAR4SMCore.InSAR4SMDataAcquisition.SoilGrids.SoilGridsDataService;
import InSAR4SMCore.InSAR4SMWebInterface.DashboardJobs;
import InSAR4SMCore.InSAR4SMWebInterface.DashboardStore;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMAOIExecution.Stage;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;
import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMExecutionRepository.ProgressUpdate;

import static InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMExecutionStatus.*;

@Service
public class InSAR4SMExecutionService {
    /** Implemented by the forthcoming authenticated scientific pipeline.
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
    private final ExecutorService worker = Executors.newSingleThreadExecutor(r -> new Thread(r,"insar4sm-job-worker"));
    private final Map<UUID,UUID> sessions = new HashMap<>();
    private UUID activeJob;
    private boolean shuttingDown;

    public InSAR4SMExecutionService(InSAR4SMExecutionRepository repository,
                                    InSAR4SMExecutionConfigurationValidator validator, InSAR4SMAuthenticationService authentication,
                                    InSAR4SMContainerService containers, DashboardJobs dashboard, DashboardStore store,
                                    AOIRepository aois, SoilGridsDataService soilGrids, ObjectProvider<ScientificPipeline> pipelineProvider) {
        this.repository=repository; this.validator=validator; this.authentication=authentication;
        this.containers=containers; this.dashboard=dashboard; this.store=store; this.aois=aois;
        this.soilGrids=soilGrids; this.pipelineProvider=pipelineProvider;
    }
    @PostConstruct public void recover() { repository.recoverInterrupted(); }
    public synchronized Map<String,Object> availability() {
        Map<String,Object> a = new LinkedHashMap<>(dashboard.getAvailability());
        ScientificPipeline p=pipelineProvider.getIfAvailable();
        a.put("scientificPipelineReady",p!=null && p.isReady());
        a.put("executionRunning",activeJob!=null);
        a.put("dockerAvailable",containers.isDockerAvailable());
        a.put("imageAvailable",containers.isImageAvailable());
        a.put("sharedVolumeAvailable",containers.isSharedVolumeAvailable());
        return a;
    }
    private ScientificPipeline requireReady() {
        if(shuttingDown || activeJob!=null) throw new IllegalStateException("Another execution is active or management is shutting down.");
        Map<String,Object> a=dashboard.getAvailability();
        for(String key:List.of("giscoAvailable","osmAvailable","gridAvailable","administrativeAvailable"))
            if(!Boolean.TRUE.equals(a.get(key))) throw new IllegalStateException("Geographic initialization is incomplete.");
        for(String key:List.of("giscoRunning","osmRunning","gridRunning","administrativeRunning","aoiRunning","soilgridsRunning"))
            if(Boolean.TRUE.equals(a.get(key))) throw new IllegalStateException("A geographic or acquisition job is active.");
        ScientificPipeline p=pipelineProvider.getIfAvailable();
        if(p==null || !p.isReady()) throw new IllegalStateException("Scientific pipeline integration is not ready.");
        if(!containers.isDockerAvailable() || !containers.isImageAvailable() || !containers.isSharedVolumeAvailable())
            throw new IllegalStateException("Docker, image or shared volume unavailable.");
        return p;
    }
    private void requireSession(UUID session) {
        if(session==null || !authentication.sessionExists(session) || !authentication.hasCredentials(session))
            throw new IllegalArgumentException("An authentication session with credentials is required.");
        if(sessions.containsValue(session)) throw new IllegalStateException("Authentication session already assigned to a job.");
    }
    public synchronized InSAR4SMExecutionJob start(InSAR4SMExecutionRequest request) {
        Objects.requireNonNull(request,"Execution request is required.");
        var copy=request.copy(); copy.validateOrThrow(); validator.validateOrThrow(copy.getConfiguration());
        ScientificPipeline p=requireReady(); requireSession(copy.getAuthenticationSessionId());
        UUID id=UUID.randomUUID();
        repository.create(id,copy.getExecutionScope(),copy.getConfiguration(),containers.resolveImageId(),copy.getAoiIds());
        sessions.put(id,copy.getAuthenticationSessionId()); launch(id,p); return get(id);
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
        ProgressUpdate safe = new ProgressUpdate(progress.stage(), progress.eventStatus(),
                progress.trackId(), progress.progressPercent(), progress.downloadedBytes(),
                progress.totalBytes(), progress.downloadSpeedBytesPerSecond(),
                progress.elapsedSeconds(), null, progress.recordedAt());
        repository.updateProgress(id,aoiId,safe);
        if (Set.of("STARTED","COMPLETED","REUSED","FAILED","CANCELLED",
                "INSUFFICIENT_DATA","CREDENTIALS_REQUIRED","NO_DATA","WARNING").contains(safe.eventStatus())) {
            repository.recordProgressEvent(id,aoiId,safe);
        }
    }
    public synchronized InSAR4SMExecutionJob pause(UUID id) {
        if(!id.equals(activeJob) || get(id).status()!=RUNNING) throw new IllegalStateException("Job is not running.");
        repository.jobStatus(id,PAUSE_REQUESTED,"Pause after current AOI"); return get(id);
    }
    public synchronized InSAR4SMExecutionJob resume(UUID id,UUID replacementSession) {
        var job=get(id); ScientificPipeline p=requireReady();
        if(!Set.of(PAUSED,CREDENTIALS_REQUIRED,INTERRUPTED).contains(job.status())) throw new IllegalStateException("Job cannot be resumed.");
        if(job.status()==INTERRUPTED && !p.canResumeInterrupted(id)) throw new IllegalStateException("Old containers and interrupted work must be reconciled first.");
        UUID old=sessions.get(id);
        UUID session=replacementSession==null?old:replacementSession;
        if(!Objects.equals(session,old)) { requireSession(session); }
        else if(session==null || !authentication.sessionExists(session) || !authentication.hasCredentials(session)) throw new IllegalArgumentException("Credentials required.");
        if(old!=null && !old.equals(session)) authentication.closeSession(old);
        sessions.put(id,session); launch(id,p); return get(id);
    }
    public InSAR4SMExecutionJob cancel(UUID id) {
        ScientificPipeline pipeline = null;
        synchronized (this) {
            var job = get(id);
            if (job.status().isTerminal()) return job;
            if (id.equals(activeJob)) {
                repository.jobStatus(id,CANCEL_REQUESTED,"Cancellation requested");
                pipeline = pipelineProvider.getIfAvailable();
            } else {
                if (job.status()==INTERRUPTED) throw new IllegalStateException("Reconcile interrupted containers before cancellation.");
                repository.cancelRemaining(id);
                closeSession(id);
            }
        }
        // Docker stop can block; do not hold the lifecycle monitor.
        if (pipeline != null) pipeline.cancel(id);
        return get(id);
    }

    private synchronized void launch(UUID id,ScientificPipeline p) {
        repository.jobStatus(id,RUNNING,"Execution started"); activeJob=id;
        try { worker.submit(()->run(id,p)); }
        catch(RejectedExecutionException e) { activeJob=null; repository.jobStatus(id,INTERRUPTED,"Worker unavailable"); throw e; }
    }
    private synchronized boolean cancelled(UUID id) { return shuttingDown || get(id).status()==CANCEL_REQUESTED || Thread.currentThread().isInterrupted(); }
    private synchronized void closeSession(UUID id) { UUID s=sessions.remove(id); if(s!=null) authentication.closeSession(s); }
    private void run(UUID id,ScientificPipeline pipeline) {
        InSAR4SMAOIExecution current=null;
        try {
            while(true) {
                synchronized(this) {
                    if(shuttingDown) { repository.jobStatus(id,INTERRUPTED,"Management stopping"); return; }
                    if(get(id).status()==CANCEL_REQUESTED) { repository.cancelRemaining(id); closeSession(id); return; }
                    if(get(id).status()==PAUSE_REQUESTED) { repository.jobStatus(id,PAUSED,"Paused between AOIs"); return; }
                    current=repository.next(id).orElse(null);
                    if(current==null) { finish(id); return; }
                }
                final var aoi=current; final var job=get(id);
                final LocalDate target=aoi.targetDate()==null?job.configuration().resolveTargetDate():aoi.targetDate();
                Stage stage=Stage.AOI_PREPARATION;
                try {
                    repository.stage(id,aoi.aoiId(),RUNNING,stage,target,null);
                    store.prepare(aoi.aoiId());
                    if(cancelled(id)) { stopCurrent(id,aoi,target); return; }
                    stage=Stage.SOILGRIDS; repository.stage(id,aoi.aoiId(),RUNNING,stage,target,null);
                    var entity=aois.findById(aoi.aoiId()).orElseThrow();
                    soilGrids.acquireData(entity);
                    if(!store.refreshSoilGridsStatus(entity)) throw new IllegalStateException("SoilGrids validation failed.");
                    if(cancelled(id)) { stopCurrent(id,aoi,target); return; }
                    stage=Stage.AUTHENTICATION; repository.stage(id,aoi.aoiId(),RUNNING,stage,target,null);
                    UUID session; synchronized(this) { session=sessions.get(id); }
                    PipelineOutcome outcome;
                    if(session==null || !authentication.hasCredentials(session)) outcome=PipelineOutcome.CREDENTIALS_REQUIRED;
                    else outcome=Objects.requireNonNull(pipeline.execute(new PipelineContext(
                            id,aoi.aoiId(),aoi.aoiCode(),target,job.configuration(),job.imageId(),session,
                            ()->cancelled(id),
                            s->repository.stage(id,aoi.aoiId(),RUNNING,s,target,null),
                            progress->publishProgress(id,aoi.aoiId(),progress))));
                    synchronized(this) {
                        if(shuttingDown && outcome!=PipelineOutcome.COMPLETED) { stopCurrent(id,aoi,target); return; }
                        if(get(id).status()==CANCEL_REQUESTED && outcome!=PipelineOutcome.COMPLETED) { stopCurrent(id,aoi,target); return; }
                        if(outcome==PipelineOutcome.CREDENTIALS_REQUIRED && get(id).status()!=CANCEL_REQUESTED) {
                            repository.stage(id,aoi.aoiId(),CREDENTIALS_REQUIRED,Stage.AUTHENTICATION,target,"Updated credentials required"); repository.jobStatus(id,CREDENTIALS_REQUIRED,"Updated credentials required"); return;
                        }
                        InSAR4SMExecutionStatus result=switch(outcome) { case COMPLETED -> COMPLETED; case INSUFFICIENT_DATA -> INSUFFICIENT_DATA; case FAILED -> FAILED; case CANCELLED,CREDENTIALS_REQUIRED -> CANCELLED; };
                        repository.stage(id,aoi.aoiId(),result,Stage.FINISHED,target,result.name());
                        if(result==CANCELLED) { repository.cancelRemaining(id); closeSession(id); return; }
                    }
                } catch(InterruptedException e) { Thread.currentThread().interrupt(); stopCurrent(id,aoi,target); return; }
                catch(Exception e) {
                    if(cancelled(id)) { stopCurrent(id,aoi,target); return; }
                    repository.stage(id,aoi.aoiId(),FAILED,Stage.FINISHED,target,"Stage failed: "+e.getClass().getSimpleName());
                }
                current=null;
            }
        } catch(Exception e) {
            if(current!=null) {
                var latest = repository.findAoi(id,current.aoiId()).orElse(null);
                if(latest!=null && !latest.status().isTerminal()) {
                    repository.stage(id,latest.aoiId(),INTERRUPTED,latest.stage(),latest.targetDate(),"Worker interrupted by internal error");
                }
            }
            repository.jobStatus(id,INTERRUPTED,"Worker failed: "+e.getClass().getSimpleName());
        } finally { synchronized(this) { if(id.equals(activeJob)) activeJob=null; } }
    }
    private synchronized void stopCurrent(UUID id,InSAR4SMAOIExecution aoi,LocalDate target) {
        boolean interrupted=shuttingDown || get(id).status()!=CANCEL_REQUESTED;
        Stage lastStage = repository.findAoi(id,aoi.aoiId()).map(InSAR4SMAOIExecution::stage).orElse(aoi.stage());
        repository.stage(id,aoi.aoiId(),interrupted?INTERRUPTED:CANCELLED,interrupted?lastStage:Stage.FINISHED,target,interrupted?"Interrupted":"Cancelled");
        if(interrupted) repository.jobStatus(id,INTERRUPTED,"Interrupted");
        else { repository.cancelRemaining(id); closeSession(id); }
    }
    private synchronized void finish(UUID id) {
        var job=get(id);
        var result=job.completedAois()==job.totalAois()?COMPLETED:job.completedAois()>0?PARTIALLY_COMPLETED:job.insufficientAois()==job.totalAois()?INSUFFICIENT_DATA:FAILED;
        repository.jobStatus(id,result,result.name()); closeSession(id);
    }
    @PreDestroy public void shutdown() {
        UUID id; synchronized(this) { shuttingDown=true; id=activeJob; }
        try {
            if(id!=null) { ScientificPipeline p=pipelineProvider.getIfAvailable(); if(p!=null) p.cancel(id); }
        } finally {
            worker.shutdownNow();
        }
        try { worker.awaitTermination(65,TimeUnit.SECONDS); } catch(InterruptedException e) { Thread.currentThread().interrupt(); }
        synchronized(this) { for(UUID job:List.copyOf(sessions.keySet())) closeSession(job); }
    }
}
