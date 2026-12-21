package InSAR4SMCore.InSAR4SMExecution.Processing;

import InSAR4SMCore.InSAR4SMExecution.Acquisition.*;
import InSAR4SMCore.InSAR4SMExecution.Acquisition.DryAcquisitionSearchService.*;
import InSAR4SMCore.InSAR4SMExecution.Acquisition.InSAR4SMDataBatchService.*;
import InSAR4SMCore.InSAR4SMExecution.Authentication.*;
import InSAR4SMCore.InSAR4SMExecution.Communication.*;
import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMPythonEventParser.PythonEvent;
import InSAR4SMCore.InSAR4SMExecution.Configuration.InSAR4SMExecutionConfiguration.SatelliteMission;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMAOIExecution.Stage;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMExecutionRepository.ProgressUpdate;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMExecutionService.*;
import InSAR4SMCore.InSAR4SMExecution.Processing.InSAR4SMProcessingResult.*;
import InSAR4SMCore.InSAR4SMExecution.Results.InSAR4SMResultService;

import com.fasterxml.jackson.databind.JsonNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.*;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;

@Service
public class InSAR4SMScientificPipeline implements ScientificPipeline {
    private static final Logger LOGGER = LoggerFactory.getLogger(InSAR4SMScientificPipeline.class);
    private static final int MINIMUM_TOTAL_ACQUISITIONS = 1;
    // The initial acquisition call counts as attempt 1 (four automatic retries).
    private static final int MAX_PROVIDER_ATTEMPTS = 5;
    private static final List<Integer> RECONNECT_DELAYS_SECONDS = List.of(30, 60, 120, 180);
    private static final Set<String> RETRYABLE_AUTHENTICATION_REASONS = Set.of(
            "CONNECTION_ERROR", "TIMEOUT", "RATE_LIMITED", "PROVIDER_UNAVAILABLE", "UNCONFIRMED");
    private final InSAR4SMContainerService containers;
    private final InSAR4SMContainerConfiguration configuration;
    private final InSAR4SMAuthenticationService authentication;
    private final InSAR4SMDataBatchService batches;
    private final DryAcquisitionSearchService drySearch;
    private final DatasetInventoryService inventory;
    private final InSAR4SMProcessingService processing;
    private final InSAR4SMResultService results;
    private final InSAR4SMDataCleanupService cleanup;
    private final InSAR4SMPythonEventParser events;
    private final int initialDays;
    private final int extensionDays;
    private final int marginMeters;
    private final LocalDate nisarFloor;
    private final ConcurrentMap<String, ActiveRun> active = new ConcurrentHashMap<>();

    private static final class ActiveRun {
        final UUID jobId;
        final boolean reserved;
        final boolean preparationOnly;
        ActiveRun(UUID jobId, boolean reserved, boolean preparationOnly) {
            this.jobId = jobId;
            this.reserved = reserved;
            this.preparationOnly = preparationOnly;
        }
        volatile boolean cancelled;
        volatile String containerExecutionId;
        volatile PipelineOutcome blockedOutcome;
        volatile Stage stage;
        BatchInputs inputs;
        PreparedAoi prepared;
    }

    public InSAR4SMScientificPipeline(
            InSAR4SMContainerService containers,
            InSAR4SMContainerConfiguration configuration,
            InSAR4SMAuthenticationService authentication,
            InSAR4SMDataBatchService batches, DryAcquisitionSearchService drySearch,
            DatasetInventoryService inventory,
            InSAR4SMProcessingService processing, InSAR4SMResultService results,
            InSAR4SMDataCleanupService cleanup, InSAR4SMPythonEventParser events,
            @Value("${insar4sm.execution.initial-search-days:90}") int initialDays,
            @Value("${insar4sm.execution.historical-extension-days:90}") int extensionDays,
            @Value("${insar4sm.execution.sar-margin-meters:125}") int marginMeters,
            @Value("${insar4sm.execution.nisar-history-floor:2025-01-01}") String nisarFloor) {
        this.containers = containers;
        this.configuration = configuration;
        this.authentication = authentication;
        this.batches = batches;
        this.drySearch = drySearch;
        this.inventory = inventory;
        this.processing = processing;
        this.results = results;
        this.cleanup = Objects.requireNonNull(cleanup);
        this.events = events;
        this.initialDays = initialDays;
        this.extensionDays = extensionDays;
        this.marginMeters = marginMeters;
        this.nisarFloor = LocalDate.parse(nisarFloor);
        if (initialDays <= 0 || extensionDays <= 0 || marginMeters < 125) {
            throw new IllegalArgumentException("Invalid scientific search configuration.");
        }
    }

    @Override public boolean isReady() {
        return "/data".equals(configuration.getContainerDataDirectory())
                && "insar4sm.java_service_integration".equals(configuration.getPythonModule());
    }

    @Override public boolean canResumeInterrupted(UUID jobId) {
        return false;
    }

    @Override public void cancel(UUID jobId) {
        active.values().forEach(run -> {
            if (run.jobId.equals(jobId)) run.cancelled = true;
        });
    }

    /**
     * The exact validated scientific inputs for one AOI. This is an in-memory
     * handoff, not a result or a durable reservation. After restart the scheduler
     * must reconstruct it from the assigned batch's local files.
     */
    public record PreparedAoi(UUID jobId, long aoiId, String aoiCode,
                              UUID batchId, LocalDate targetDate, String imageId,
                              BatchInputs inputs, DryAcquisitionSearchResult drySearch) {
        public PreparedAoi {
            Objects.requireNonNull(jobId);
            Objects.requireNonNull(batchId);
            Objects.requireNonNull(aoiCode);
            Objects.requireNonNull(targetDate);
            Objects.requireNonNull(imageId);
            Objects.requireNonNull(inputs);
            Objects.requireNonNull(drySearch);
            if (aoiId <= 0 || !batchId.equals(inputs.batchId())
                    || !aoiCode.equals(drySearch.aoiCode())
                    || !targetDate.equals(drySearch.targetDate())
                    || !drySearch.isSuccessful() || drySearch.getEligibleTracks().isEmpty()) {
                throw new IllegalArgumentException("Invalid prepared AOI.");
            }
        }
    }

    public record BatchExecution(PipelineOutcome outcome, BatchInputs inputs, PreparedAoi prepared) {
        public BatchExecution(PipelineOutcome outcome, BatchInputs inputs) {
            this(outcome, inputs, null);
        }
    }

    @Override public PipelineOutcome execute(PipelineContext context) {
        throw new IllegalStateException("Batch scheduling context is required.");
    }

    public BatchExecution executeSeed(PipelineContext context, InSAR4SMDataBatch batch,
                                      String batchAoiFile) throws Exception {
        Objects.requireNonNull(batchAoiFile);
        if (context.aoiId() != batch.getInitialAoiId()
                || !context.aoiCode().equals(batch.getInitialAoiCode())) {
            throw new IllegalArgumentException("Seed AOI mismatch.");
        }
        return executeBatch(context, batch, batchAoiFile, null, false, false);
    }

    public BatchExecution executeLocal(PipelineContext context, InSAR4SMDataBatch batch,
                                       BatchInputs inputs) throws Exception {
        return executeBatch(context, batch, null, Objects.requireNonNull(inputs), false, false);
    }

    public record BatchPreparation(PipelineOutcome outcome, BatchInputs inputs, PreparedAoi prepared) {
        public BatchPreparation(PipelineOutcome outcome, BatchInputs inputs) {
            this(outcome, inputs, null);
        }
        public boolean eligible() {
            return outcome == PipelineOutcome.COMPLETED && prepared != null;
        }
    }

    private static BatchPreparation asPreparation(BatchExecution execution) {
        return new BatchPreparation(execution.outcome(), execution.inputs(), execution.prepared());
    }

    /** Prepare the seed, including historical extension and dry assessment, without persisting results. */
    public BatchPreparation prepareSeed(PipelineContext context, InSAR4SMDataBatch batch,
                                      String batchAoiFile) throws Exception {
        Objects.requireNonNull(batchAoiFile);
        if (context.aoiId() != batch.getInitialAoiId()
                || !context.aoiCode().equals(batch.getInitialAoiCode())) {
            throw new IllegalArgumentException("Seed AOI mismatch.");
        }
        return asPreparation(executeBatch(context, batch, batchAoiFile, null, false, true));
    }

    /** Scheduler owns the AOI lease through persistence and outcome recording. */
    public BatchExecution executeLocalReserved(PipelineContext context, InSAR4SMDataBatch batch,
                                               BatchInputs inputs) throws Exception {
        return executeBatch(context, batch, null, Objects.requireNonNull(inputs), true, false);
    }

    /** Screen a reserved candidate without persisting soil moisture contributions. */
    public BatchPreparation prepareLocalReserved(PipelineContext context, InSAR4SMDataBatch batch,
                                               BatchInputs inputs) throws Exception {
        return asPreparation(executeBatch(context, batch, null, Objects.requireNonNull(inputs), true, true));
    }

    /**
     * Execute only the scientific processing and persistence of a prepared AOI.
     * The scheduler must already have finalized batch membership and reserved
     * the AOI. This path never acquires data or repeats the dry-acquisition search.
     */
    public BatchExecution executePreparedReserved(PipelineContext context, InSAR4SMDataBatch batch,
                                                  PreparedAoi prepared) throws Exception {
        Objects.requireNonNull(prepared);
        return executeBatch(context, batch, null, prepared.inputs(), true, false, prepared);
    }

    private BatchExecution executeBatch(PipelineContext context, InSAR4SMDataBatch batch,
                                        String batchAoiFile, BatchInputs inputs,
                                        boolean reserved, boolean preparationOnly) throws Exception {
        return executeBatch(context, batch, batchAoiFile, inputs, reserved, preparationOnly, null);
    }

    private BatchExecution executeBatch(PipelineContext context, InSAR4SMDataBatch batch,
                                        String batchAoiFile, BatchInputs inputs,
                                        boolean reserved, boolean preparationOnly,
                                        PreparedAoi prepared) throws Exception {
        Objects.requireNonNull(context);
        Objects.requireNonNull(batch);
        if (!batch.getJobId().equals(context.jobId())
                || !batch.getTargetDate().equals(context.targetDate())) {
            throw new IllegalArgumentException("Batch job or target date mismatch.");
        }
        if (reserved && !batch.getActiveAoiIds().contains(context.aoiId())) {
            throw new IllegalStateException("AOI reservation required.");
        }
        ActiveRun run = new ActiveRun(context.jobId(), reserved, preparationOnly);
        run.inputs = inputs;
        run.prepared = prepared;
        if (active.putIfAbsent(context.aoiCode(), run) != null) {
            throw new IllegalStateException("Scientific pipeline already active for this AOI.");
        }
        ScheduledExecutorService cancellation = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "insar4sm-container-cancellation");
            thread.setDaemon(true);
            return thread;
        });
        cancellation.scheduleWithFixedDelay(() -> {
            try {
                String id = run.containerExecutionId;
                if ((run.cancelled || context.cancellationRequested().getAsBoolean()) && id != null) containers.cancelExecution(id);
            } catch (RuntimeException ignored) {
                LOGGER.warn("Container cancellation check failed for job {}.", context.jobId());
            }
        }, 0, 250, TimeUnit.MILLISECONDS);
        boolean preparationSucceeded = false;
        try {
            PipelineOutcome outcome = executeInternal(context, run, batch, batchAoiFile);
            preparationSucceeded = preparationOnly && outcome == PipelineOutcome.COMPLETED
                    && run.prepared != null;
            return new BatchExecution(outcome, run.inputs,
                    preparationSucceeded ? run.prepared : null);
        } catch (CancellationException ex) {
            return new BatchExecution(PipelineOutcome.CANCELLED, run.inputs);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return new BatchExecution(PipelineOutcome.CANCELLED, run.inputs);
        } catch (PipelineBlocked ex) {
            return new BatchExecution(ex.outcome, run.inputs);
        } catch (Exception ex) {
            if (isCancelled(context, run)) return new BatchExecution(PipelineOutcome.CANCELLED, run.inputs);
            // These are local result-validation messages, not raw provider output.
            // Keep credential-bearing provider exceptions out of the management log.
            if (ex.getClass() == IOException.class
                    && (run.stage == Stage.VALIDATION || run.stage == Stage.RESULTS)) {
                LOGGER.warn("Scientific pipeline failed for AOI {} at {}: {}: {}",
                        context.aoiCode(), run.stage, ex.getClass().getSimpleName(), ex.getMessage());
            } else {
                LOGGER.warn("Scientific pipeline failed for AOI {} at {}: {}",
                        context.aoiCode(), run.stage, ex.getClass().getSimpleName());
            }
            return new BatchExecution(PipelineOutcome.FAILED, run.inputs);
        } finally {
            String id = run.containerExecutionId;
            if (id != null && containers.isExecutionActive(id)) containers.cancelExecution(id);
            cancellation.shutdownNow();
            // Passing SAR coverage alone is not membership: reject candidates
            // that failed dry assessment or stopped before preparation completed.
            if (preparationOnly && !preparationSucceeded) {
                try {
                    batch.removeCandidate(context.aoiId());
                } catch (IllegalStateException ex) {
                    LOGGER.warn("Could not clear unfinished preparation for job {}, AOI {}.",
                            context.jobId(), context.aoiCode());
                }
            }
            active.remove(context.aoiCode(), run);
        }
    }

    private PipelineOutcome executeInternal(PipelineContext c, ActiveRun run,
                                            InSAR4SMDataBatch batch, String batchAoiFile) throws Exception {
        checkCancelled(c, run);
        if (run.prepared != null) {
            validatePrepared(c, batch, run.prepared);
            return processPreparedSearch(c, run, batch, run.prepared.drySearch());
        }
        boolean seed = batchAoiFile != null;
        if (c.configuration().getSatelliteMission() != SatelliteMission.NISAR)
            throw new IllegalArgumentException("Only NISAR is supported.");
        int minimum = c.configuration().getMinimumDryAcquisitions();
        LocalDate target = c.targetDate();
        if (target.isBefore(nisarFloor)) return PipelineOutcome.INSUFFICIENT_DATA;
        Instant end = target.atTime(23, 59, 59).toInstant(ZoneOffset.UTC);
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        final Instant searchEnd = end.isAfter(now) ? now : end;
        LocalDate initial = target.minusDays(initialDays);
        if (initial.isBefore(nisarFloor)) initial = nisarFloor;
        if (!seed) {
            validateBatchInputs(c, batch, run.inputs);
            initial = run.inputs.start().atZone(ZoneOffset.UTC).toLocalDate();
        } else {
            report(c, run, Stage.AUTHENTICATION);
            UUID session = c.authenticationSessionId();
            if (session == null || !authentication.sessionExists(session)
                    || !authentication.hasCredentials(session)
                    || !authentication.isVerifiedFor(session, "NISAR", c.imageId())) {
                return PipelineOutcome.CREDENTIALS_REQUIRED;
            }
        }
        LocalDate floor = seed ? nisarFloor : initial;
        // A reused batch must be assessed over its actual acquisition window.
        String aoi = c.aoiCode();
        UUID batchId = batch.getBatchId();
        String soilDirectory = configuration.getSoilGridsDirectory() + "/" + aoi;
        String executionId = newId();
        DryAcquisitionEvaluator evaluator =
                (id, code, mission, window, required, cancelled) -> {
                    try {
                        checkCancelled(c, run);
                        Instant start = window.startDate().atStartOfDay().toInstant(ZoneOffset.UTC);
                        if (seed) {
                            if (!start.isBefore(searchEnd)) return new SearchAssessment(List.of(), false);
                            run.inputs = null;
                            report(c, run, Stage.SAR);
                            run.inputs = acquireWithReconnect(c, run, batch, batchAoiFile, start, searchEnd);
                        }
                        report(c, run, Stage.COVERAGE_CHECK);
                        CoverageAssessment coverage = invoke(c, run, newId(), operationId ->
                                run.reserved
                                        ? batches.assessBatchCoverageReserved(batch, run.inputs, operationId,
                                                c.aoiId(), code, c.imageId(), batchProgress(c, run))
                                        : batches.assessBatchCoverage(batch, run.inputs, operationId,
                                                c.aoiId(), code, c.imageId(), batchProgress(c, run)));
                        if (!coverage.fullyCovered()) return new SearchAssessment(List.of(), false);
                        report(c, run, Stage.LOCAL_BATCH_REUSE);
                        LocalInputs prepared = invoke(c, run, newId(), operationId ->
                                run.reserved
                                        ? batches.prepareFromBatchReserved(batch, run.inputs, operationId,
                                                c.aoiId(), code, c.imageId(), batchProgress(c, run))
                                        : batches.prepareFromBatch(batch, run.inputs, operationId,
                                                c.aoiId(), code, c.imageId(), batchProgress(c, run)));
                        JsonNode stacks = prepared.sarEvent().payload().path("stacks");
                        if (!stacks.isArray() || stacks.isEmpty()
                                || prepared.sarEvent().payload().path("stack_count").asInt(-1) != stacks.size()) {
                            throw new IOException("Missing validated SAR stack descriptors.");
                        }
                        InputDescriptor meteo = descriptor(prepared.era5Event().payload(),
                                "era5/batches/" + batchId + "/");
                        List<TrackInput> trackInputs = new ArrayList<>();
                        for (JsonNode stack : stacks) {
                            checkCancelled(c, run);
                            InputDescriptor input = descriptor(stack, "sar/" + code + "/NISAR/");
                            if (!java.nio.file.Path.of(input.path()).getParent().getFileName()
                                    .toString().endsWith("_batch_" + batchId)) {
                                throw new IOException("SAR stack outside active batch.");
                            }
                            trackInputs.add(new TrackInput(text(stack, "trackId"), input, meteo));
                        }
                        report(c, run, Stage.DRY_ACQUISITIONS);
                        return invoke(c, run, id, operationId -> drySearch.evaluatePreparedTracks(
                                operationId, code, mission, window, required, soilDirectory + "/sand.tif",
                                soilDirectory + "/clay.tif", trackInputs, batchId, c.imageId(),
                                () -> isCancelled(c, run), progress(c, "dry-acquisitions")));
                    } catch (BatchOperationException ex) {
                        InSAR4SMContainerResult result = ex.getResult();
                        if (result.isNoData() && !isCancelled(c, run))
                            return new SearchAssessment(List.of(), false);
                        try {
                            requireSuccess(c, run, result, result.getCommand(), null);
                        } catch (PipelineBlocked blocked) {
                            run.blockedOutcome = blocked.outcome;
                            throw blocked;
                        }
                        throw ex;
                    }
                };
        DryAcquisitionSearchResult search;
        if (seed) {
            search = drySearch.execute(executionId, aoi, SatelliteMission.NISAR, target,
                    minimum, initial, floor, extensionDays, evaluator,
                    () -> isCancelled(c, run), attempt -> {});
        } else {
            SearchWindow window = new SearchWindow(initial, target);
            Instant started = Instant.now();
            SearchAssessment assessment;
            try {
                assessment = evaluator.evaluate(executionId, aoi, SatelliteMission.NISAR,
                        window, minimum, () -> isCancelled(c, run));
            } catch (Exception ex) {
                if (run.blockedOutcome != null) return run.blockedOutcome;
                throw ex;
            }
            Instant completed = Instant.now();
            boolean sufficient = drySearch.hasEnoughDryAcquisitions(assessment.tracks(), minimum);
            search = new DryAcquisitionSearchResult(executionId, aoi, SatelliteMission.NISAR,
                    target, minimum, sufficient ? SearchStatus.COMPLETED : SearchStatus.INSUFFICIENT_DATA,
                    window, started, completed, List.of(new SearchAttempt(1, window, started,
                    completed, assessment.tracks(), true)), assessment.tracks(), null);
        }
        if (run.blockedOutcome != null) return run.blockedOutcome;
        if (search.isCancelled() || isCancelled(c, run)) return PipelineOutcome.CANCELLED;
        if (search.isInsufficientData()) return PipelineOutcome.INSUFFICIENT_DATA;
        if (!search.isSuccessful()) return PipelineOutcome.FAILED;
        // Preparation success means eligibility only, never a committed AOI.
        // Transfer these exact descriptors to a processing worker; do not rebuild
        // stacks, redo the dry search or extend history after assigning members.
        if (run.preparationOnly) {
            validateBatchInputs(c, batch, run.inputs);
            if (!batch.isFullyCovered(c.aoiId()) || search.getEligibleTracks().isEmpty())
                return PipelineOutcome.INSUFFICIENT_DATA;
            run.prepared = new PreparedAoi(c.jobId(), c.aoiId(), c.aoiCode(), batchId,
                    target, c.imageId(), run.inputs, search);
            report(c, run, Stage.READY);
            return PipelineOutcome.COMPLETED;
        }
        return processPreparedSearch(c, run, batch, search);
    }

    private void validateBatchInputs(PipelineContext c, InSAR4SMDataBatch batch, BatchInputs inputs) {
        if (inputs == null || !batch.isReady() || !batch.getBatchId().equals(inputs.batchId())
                || !inputs.start().equals(batch.getHistoricalStart())
                || !inputs.end().equals(batch.getHistoricalEnd())
                || Double.compare(inputs.minimumNisarCoveragePercent(),
                    c.configuration().getMinimumNisarCoveragePercent()) != 0) {
            throw new IllegalStateException("Batch inputs or coverage threshold do not match this job.");
        }
    }

    private void validatePrepared(PipelineContext c, InSAR4SMDataBatch batch, PreparedAoi prepared) {
        validateBatchInputs(c, batch, prepared.inputs());
        DryAcquisitionSearchResult search = prepared.drySearch();
        if (!prepared.jobId().equals(c.jobId()) || prepared.aoiId() != c.aoiId()
                || !prepared.aoiCode().equals(c.aoiCode())
                || !prepared.batchId().equals(batch.getBatchId())
                || !prepared.targetDate().equals(c.targetDate())
                || !prepared.imageId().equals(c.imageId())
                || search.minimumDryAcquisitions() != c.configuration().getMinimumDryAcquisitions()
                || search.satelliteMission() != c.configuration().getSatelliteMission()
                || !batch.getActiveAoiIds().contains(c.aoiId())
                || !batch.isFullyCovered(c.aoiId()) || batch.isProcessed(c.aoiId())
                || !search.isSuccessful() || search.getEligibleTracks().isEmpty()) {
            throw new IllegalStateException("Prepared AOI does not match the reserved processing task.");
        }
    }

    private PipelineOutcome processPreparedSearch(PipelineContext c, ActiveRun run,
                                                   InSAR4SMDataBatch batch,
                                                   DryAcquisitionSearchResult search) throws Exception {
        checkCancelled(c, run);
        validateBatchInputs(c, batch, run.inputs);
        String executionId = search.executionId();
        UUID batchId = batch.getBatchId();
        List<TrackAssessment> ranked = batch.rankEligibleTracks(search.getEligibleTracks());
        if (ranked.isEmpty()) return PipelineOutcome.INSUFFICIENT_DATA;
        batch.markProcessing();
        for (TrackAssessment track : ranked) {
            checkCancelled(c, run);
            DryAcquisitionSearchResult selected = new DryAcquisitionSearchResult(
                    search.executionId(), search.aoiCode(), search.satelliteMission(),
                    search.targetDate(), search.minimumDryAcquisitions(), search.status(),
                    search.finalSearchWindow(), search.startedAt(), search.completedAt(),
                    search.attempts(), List.of(track), search.errorMessage());
            report(c, run, Stage.PROCESSING);
            var processed = invoke(c, run, executionId, id -> processing.executeWithManifest(
                    id, selected, batchId, c.imageId(), progress(c, "process")));
            var outcome = processed.containerResult();
            if (isCancelled(c, run) || outcome.isCancelled()) return PipelineOutcome.CANCELLED;
            if (!outcome.isSuccessful()) {
                if (outcome.isNoData() || events.findTerminalEvent(outcome.getStandardOutput(), "process")
                        .filter(PythonEvent::isInsufficientData).isPresent()) {
                    batch.recordTrackOutcome(c.aoiId(), track.trackId(), InSAR4SMDataBatch.TrackOutcome.INSUFFICIENT_DATA);
                    LOGGER.info("Track {} has insufficient processing data; trying next eligible track.", track.trackId());
                    continue;
                }
                requireSuccess(c, run, outcome, "process", null);
            }
            report(c, run, Stage.VALIDATION);
            InSAR4SMProcessingResult validated = toProcessingResult(c, processed);
            report(c, run, Stage.RESULTS);
            // Never fall back after persistence begins: commit may already have succeeded.
            var persisted = results.persist(c, validated);
            if (persisted.isEmpty()
                    || persisted.stream().noneMatch(result -> result.hasValidSoilMoistureValues())) {
                // Older pinned Python images may still export empty observations.
                // Do not mark the AOI processed or authorize deletion in that case.
                throw new IOException("No valid daily soil moisture contributions persisted.");
            }
            batch.recordTrackOutcome(c.aoiId(), track.trackId(), InSAR4SMDataBatch.TrackOutcome.SUCCESS);
            LOGGER.info("Track {} successfully committed for job {}, AOI {}.", track.trackId(), c.jobId(), c.aoiCode());
            batch.markProcessed(c.aoiId());

            // The results repository has returned from its aggregate/ledger
            // transaction. Delete only this committed attempt's output tree,
            // not the reusable SAR/ERA5/DEM inputs or any other AOI's files.
            // The scheduler remains responsible for batch-level cleanup.
            try {
                cleanup.cleanupCommittedResult(batch, validated);
            } catch (RuntimeException exception) {
                // A cleanup problem must never turn a committed contribution
                // into a failed scientific run or trigger a different track.
                // Keep remaining files for inspection; the database is final.
                LOGGER.warn("Committed result cleanup did not complete for job {}, AOI {}, attempt {}: {}",
                        c.jobId(), c.aoiCode(), validated.getProcessingAttemptId(),
                        exception.getClass().getSimpleName());
            }
            return PipelineOutcome.COMPLETED;
        }
        return PipelineOutcome.INSUFFICIENT_DATA;
    }

    /**
     * Retry only authenticated acquisition failures, not scientific processing or
     * result persistence. Reuse the identical batch, window, pinned image and
     * job-owned credentials. The acquisition service validates/reuses retained files.
     */
    private BatchInputs acquireWithReconnect(PipelineContext c, ActiveRun run,
                                             InSAR4SMDataBatch batch, String batchAoiFile,
                                             Instant start, Instant end) throws Exception {
        // Counters belong to this acquisition window, never to the job or session.
        // Each provider gets a fresh budget once its acquisition succeeds.
        Map<String, Integer> failedAttempts = new HashMap<>();
        boolean retrying = false;
        while (true) {
            checkCancelled(c, run);
            if (containers.storageInterruptionReason().isPresent()) {
                throw new PipelineBlocked(PipelineOutcome.FAILED);
            }
            try {
                BatchInputs inputs = invoke(c, run, newId(), operationId -> batches.acquireBatch(
                        batch, operationId, batchAoiFile, start, end, marginMeters,
                        MINIMUM_TOTAL_ACQUISITIONS, c.configuration().getMinimumNisarCoveragePercent(),
                        c.imageId(), c.authenticationSessionId(), batchProgress(c, run),
                        () -> isCancelled(c, run)));
                if (retrying) {
                    LOGGER.info("Provider acquisition resumed for job {}, AOI {}, batch {}.",
                            c.jobId(), c.aoiCode(), batch.getBatchId());
                }
                return inputs;
            } catch (BatchOperationException ex) {
                InSAR4SMContainerResult result = ex.getResult();
                checkCancelled(c, run);
                if (result.isCancelled() || containers.storageInterruptionReason().isPresent()) {
                    throw ex;
                }
                String operation = result.getCommand();
                String provider;
                if ("nisar-batch-acquire".equals(operation)) {
                    provider = "NASA";
                } else if ("era5-batch-acquire".equals(operation)) {
                    provider = "COPERNICUS";
                    // Reaching ERA5 proves NISAR completed successfully in this
                    // call. Any future NASA failure is a new incident.
                    failedAttempts.remove("NASA");
                } else {
                    throw ex;
                }
                if (!result.isAuthenticationFailed() || result.isCredentialsRequired()) {
                    throw ex;
                }
                String reason = events.findTerminalEvent(result.getStandardOutput(), operation)
                        .map(event -> event.payload().path("reason").asText("UNCONFIRMED"))
                        .orElse("UNCONFIRMED").toUpperCase(Locale.ROOT);
                // Never retry confirmed rejection, permission/client/TLS errors,
                // or an unrelated acquisition error as a transient connection issue.
                if (!RETRYABLE_AUTHENTICATION_REASONS.contains(reason)) {
                    throw ex;
                }
                int failed = failedAttempts.merge(provider, 1, Integer::sum);
                if (failed >= MAX_PROVIDER_ATTEMPTS) {
                    LOGGER.warn("{} reconnect attempts exhausted ({}/{}) for job {}, AOI {}, batch {}: {}.",
                            provider, failed, MAX_PROVIDER_ATTEMPTS,
                            c.jobId(), c.aoiCode(), batch.getBatchId(), reason);
                    // The existing requireSuccess/ExecutionService path retains
                    // the batch and presents Update Credentials and Resume.
                    throw ex;
                }
                int delay = RECONNECT_DELAYS_SECONDS.get(failed - 1);
                String message = String.format(Locale.ROOT,
                        "%s reconnect attempt %d/%d in %d seconds (%s).",
                        provider, failed + 1, MAX_PROVIDER_ATTEMPTS, delay, reason);
                LOGGER.warn("{} Job {}, AOI {}, batch {}.",
                        message, c.jobId(), c.aoiCode(), batch.getBatchId());
                report(c, run, Stage.AUTHENTICATION);
                c.progressReporter().accept(new ProgressUpdate("authentication-retry", "WARNING",
                        null, null, null, null, null, null, message, Instant.now()));
                waitForReconnect(c, run, delay);
                retrying = true;
            }
        }
    }

    private void waitForReconnect(PipelineContext c, ActiveRun run, int delaySeconds)
            throws InterruptedException, PipelineBlocked {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(delaySeconds);
        while (true) {
            checkCancelled(c, run);
            if (containers.storageInterruptionReason().isPresent()) {
                throw new PipelineBlocked(PipelineOutcome.FAILED);
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) return;
            TimeUnit.NANOSECONDS.sleep(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(250)));
        }
    }

    private Consumer<String> batchProgress(PipelineContext c, ActiveRun run) {
        return line -> events.parse(line).ifPresent(event -> {
            if (event.aoiCode() != null && !c.aoiCode().equals(event.aoiCode())) return;
            String stage = event.stage();
            if (event.isStarted()) {
                if (stage.endsWith("-batch-coverage")) report(c, run, Stage.COVERAGE_CHECK);
                else if (stage.endsWith("-batch-local")) report(c, run, Stage.LOCAL_BATCH_REUSE);
                else if (stage.startsWith("nisar-batch-")) report(c, run, Stage.SAR);
                else if (stage.startsWith("dem-batch-")) report(c, run, Stage.DEM);
                else if (stage.startsWith("era5-batch-")) report(c, run, Stage.ERA5);
            }
            c.progressReporter().accept(event.toProgressUpdate());
        });
    }

    private void requireSuccess(PipelineContext c, ActiveRun run, InSAR4SMContainerResult result,
                                String stage, String defaultProvider) throws PipelineBlocked {
        if (isCancelled(c, run) || result.isCancelled()) throw new PipelineBlocked(PipelineOutcome.CANCELLED);
        if (result.isSuccessful()) return;
        if (result.isCredentialsRequired() || result.isAuthenticationFailed()) {
            String provider = events.findTerminalEvent(result.getStandardOutput(), stage)
                    .map(PythonEvent::provider).orElse(defaultProvider);
            boolean nasa = provider == null || "NASA".equalsIgnoreCase(provider);
            boolean cds = provider == null || "COPERNICUS".equalsIgnoreCase(provider) || "CDS".equalsIgnoreCase(provider);
            if (!nasa && !cds) { nasa = true; cds = true; }
            UUID session = c.authenticationSessionId();
            if (authentication.sessionExists(session)) {
                if (result.isCredentialsRequired()) {
                    if (nasa) authentication.markNasaCredentialsRequired(session);
                    if (cds) authentication.markCopernicusCredentialsRequired(session);
                } else {
                    if (nasa) authentication.markNasaAuthenticationFailed(session);
                    if (cds) authentication.markCopernicusAuthenticationFailed(session);
                }
            }
            throw new PipelineBlocked(PipelineOutcome.CREDENTIALS_REQUIRED);
        }
        throw new PipelineBlocked(PipelineOutcome.FAILED);
    }

    private Consumer<String> progress(PipelineContext c, String stage) {
        return line -> events.parse(line).filter(event -> event.matchesStage(stage))
                .filter(event -> event.aoiCode() == null || c.aoiCode().equals(event.aoiCode()))
                .ifPresent(event -> c.progressReporter().accept(event.toProgressUpdate()));
    }

    private InputDescriptor descriptor(JsonNode node, String expectedPrefix) throws IOException {
        String path = text(node, "path");
        String relative = text(node, "relativePath");
        if (!relative.startsWith(expectedPrefix) || !path.equals("/data/" + relative)) {
            throw new IOException("Acquisition path mismatch.");
        }
        inventory.resolveDatasetPath(relative);
        return new InputDescriptor(path, text(node, "sha256"), positiveLong(node, "sizeBytes"));
    }

    private InSAR4SMProcessingResult toProcessingResult(PipelineContext c,
                                                        InSAR4SMProcessingService.ProcessingRun run) throws IOException {
        JsonNode root = Objects.requireNonNull(run.resultManifest(), "Validated result manifest required.");
        List<TrackProcessingResult> tracks = new ArrayList<>();
        for (JsonNode track : array(root, "trackResults")) {
            tracks.add(new TrackProcessingResult(text(track, "trackId"),
                    ProcessingStatus.valueOf(text(track, "status")),
                    dates(track, "sarAcquisitionDates"), dates(track, "dryAcquisitionDates"),
                    dates(track, "resultAcquisitionDates"), instant(track, "startedAt"),
                    instant(track, "completedAt"), outputFiles(track, "outputFiles"),
                    optionalText(track, "errorMessage")));
        }
        return new InSAR4SMProcessingResult(text(root, "executionId"), text(root, "processingAttemptId"),
                c.aoiId(), text(root, "aoiCode"), SatelliteMission.valueOf(text(root, "satelliteMission")),
                LocalDate.parse(text(root, "targetDate")), LocalDate.parse(text(root, "historicalStartDate")),
                LocalDate.parse(text(root, "historicalEndDate")), c.configuration().getMinimumDryAcquisitions(),
                ProcessingStatus.valueOf(text(root, "status")), run.containerResult().getImageReference(),
                text(root, "imageId"), text(root, "algorithmVersion"), run.resultManifestRelativePath(),
                instant(root, "requestedAt"), instant(root, "startedAt"), instant(root, "completedAt"),
                instant(root, "validatedAt"), tracks, outputFiles(root, "additionalOutputFiles"),
                run.containerResult(), optionalText(root, "errorMessage"));
    }

    private static List<OutputFile> outputFiles(JsonNode parent, String field) throws IOException {
        List<OutputFile> files = new ArrayList<>();
        for (JsonNode node : array(parent, field)) {
            if (!node.path("validated").isBoolean() || !node.path("validated").booleanValue()) {
                throw new IOException("Unvalidated output file.");
            }
            files.add(new OutputFile(OutputType.valueOf(text(node, "outputType")),
                    OutputFormat.valueOf(text(node, "outputFormat")), text(node, "relativePath"),
                    optionalText(node, "trackId"), optionalInstant(node, "acquisitionDate"),
                    instant(node, "generatedAt"), instant(node, "validatedAt"), positiveLong(node, "sizeBytes"),
                    text(node, "checksum"), optionalText(node, "coordinateReferenceSystem"),
                    optionalText(node, "measurementUnit"), true));
        }
        return files;
    }

    private static List<Instant> dates(JsonNode parent, String field) throws IOException {
        List<Instant> dates = new ArrayList<>();
        for (JsonNode value : array(parent, field)) {
            if (!value.isTextual()) throw new IOException("Invalid acquisition timestamp.");
            dates.add(Instant.parse(value.textValue()));
        }
        return dates;
    }

    private static JsonNode array(JsonNode parent, String field) throws IOException {
        JsonNode value = parent.path(field);
        if (!value.isArray()) throw new IOException("Missing array: " + field);
        return value;
    }
    private static String text(JsonNode parent, String field) throws IOException {
        String value = optionalText(parent, field);
        if (value == null || value.isBlank()) throw new IOException("Missing field: " + field);
        return value;
    }
    private static String optionalText(JsonNode parent, String field) {
        JsonNode value = parent.path(field);
        return value.isTextual() ? value.textValue() : null;
    }
    private static Instant instant(JsonNode parent, String field) throws IOException {
        return Instant.parse(text(parent, field));
    }
    private static Instant optionalInstant(JsonNode parent, String field) {
        String value = optionalText(parent, field);
        return value == null ? null : Instant.parse(value);
    }
    private static long positiveLong(JsonNode parent, String field) throws IOException {
        JsonNode value = parent.path(field);
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() <= 0)
            throw new IOException("Invalid positive integer: " + field);
        return value.longValue();
    }
    private static String newId() { return UUID.randomUUID().toString(); }
    private boolean isCancelled(PipelineContext c, ActiveRun run) {
        return run.cancelled || c.cancellationRequested().getAsBoolean() || Thread.currentThread().isInterrupted();
    }
    private void checkCancelled(PipelineContext c, ActiveRun run) {
        if (isCancelled(c, run)) throw new CancellationException("Scientific execution cancelled.");
    }
    private void report(PipelineContext c, ActiveRun run, Stage stage) {
        checkCancelled(c, run);
        run.stage = stage;
        c.reporter().report(stage);
    }
    @FunctionalInterface private interface Operation<T> { T execute(String executionId) throws Exception; }
    private <T> T invoke(PipelineContext c, ActiveRun run, String id, Operation<T> operation) throws Exception {
        checkCancelled(c, run);
        run.containerExecutionId = id;
        try {
            checkCancelled(c, run);
            return operation.execute(id);
        } finally {
            if (containers.isExecutionActive(id)) containers.cancelExecution(id);
            run.containerExecutionId = null;
        }
    }
    private static final class PipelineBlocked extends Exception {
        private final PipelineOutcome outcome;
        PipelineBlocked(PipelineOutcome outcome) { super(outcome.name()); this.outcome = outcome; }
    }
}
