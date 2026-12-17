package InSAR4SMCore.InSAR4SMExecution.Communication;

import InSAR4SMCore.InSAR4SMStorage.InSAR4SMStorageService;
import InSAR4SMCore.InSAR4SMExecution.Resources.InSAR4SMResourceConfiguration;
import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.async.ResultCallback;
import com.github.dockerjava.api.model.Bind;
import com.github.dockerjava.api.model.Frame;
import com.github.dockerjava.api.model.HostConfig;
import com.github.dockerjava.api.model.LogConfig;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.github.dockerjava.api.model.StreamType;
import com.github.dockerjava.api.model.Volume;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static InSAR4SMCore.InSAR4SMExecution.Communication
        .InSAR4SMContainerResult.ExecutionStatus;

@Service
public class InSAR4SMContainerService {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(
                    InSAR4SMContainerService.class
            );

    private static final int MAX_LINE_BYTES = 4 * 1024 * 1024;
    private static final int MAX_LOG_CHARACTERS = MAX_LINE_BYTES + 1;
    private static final String EVENT_PREFIX = "INSAR4SM_EVENT ";
    private static final Set<String> AUTHENTICATED_OPERATIONS =
            Set.of(
                    "authenticate",
                    "era5",
                    "sar",
                    "nisar-batch-acquire",
                    "era5-batch-acquire"
            );

    private static final Set<String> OFFLINE_OPERATIONS =
            Set.of(
                    "nisar-batch-coverage",
                    "nisar-batch-local",
                    "dem-batch-coverage",
                    "dem-batch-local",
                    "era5-batch-coverage",
                    "era5-batch-local",
                    "dry-acquisitions",
                    "process",
                    "run"
            );
    private static final ObjectMapper JSON = new ObjectMapper();

    private static final Set<String> ALLOWED_OPERATIONS =
            Set.of(
                    "authenticate",
                    "dem",
                    "era5",
                    "sar",
                    "dry-acquisitions",
                    "process",
                    "run",
                    "nisar-batch-acquire",
                    "nisar-batch-coverage",
                    "nisar-batch-local",
                    "dem-batch-acquire",
                    "dem-batch-coverage",
                    "dem-batch-local",
                    "era5-batch-acquire",
                    "era5-batch-coverage",
                    "era5-batch-local"
            );

    private final DockerClient dockerClient;

    private final InSAR4SMContainerConfiguration configuration;

    private final InSAR4SMStorageService storageService;
    private final InSAR4SMResourceConfiguration resourceConfiguration;

    // A small emergency reserve protects management database/log writes.
    // The recommended installation space (5 GB) remains advisory only.
    private final long emergencyReserveBytes;

    // Shared storage interruption across scientific workers. Preserve a storage stop reason
    // even if free space recovers before the Java worker sees the outcome.
    private final AtomicReference<String> storageInterruption =
            new AtomicReference<>();

    private final ConcurrentMap<String, ActiveExecution>
            activeExecutions = new ConcurrentHashMap<>();

    private static class ActiveExecution {

        private volatile String containerId;

        private volatile boolean cancellationRequested;
        private volatile boolean storageMonitoring;
        private volatile String storageStopReason;
    }

    public InSAR4SMContainerService(
            @Qualifier("inSAR4SMImagePullClient")
            DockerClient dockerClient,
            InSAR4SMContainerConfiguration configuration,
            InSAR4SMStorageService storageService,
            InSAR4SMResourceConfiguration resourceConfiguration,
            @Value("${insar4sm.storage.emergency-reserve-bytes:67108864}")
            long emergencyReserveBytes) {

        if (emergencyReserveBytes < 0) {
            throw new IllegalArgumentException("Invalid storage emergency reserve.");
        }

        this.dockerClient = dockerClient;
        this.configuration = configuration;
        this.storageService = storageService;
        this.resourceConfiguration = Objects.requireNonNull(resourceConfiguration);
        this.emergencyReserveBytes = emergencyReserveBytes;
    }

    /** Live measurement; never uses the 5 GB installer recommendation as a hard limit. */
    public Optional<String> storageBlockReason() {
        try {
            var snapshot = storageService.getStorageSnapshot();
            if (snapshot.usableBytes() <= emergencyReserveBytes) {
                return Optional.of("Shared storage is critically low; free space before resuming.");
            }
            return Optional.empty();
        } catch (IOException | RuntimeException exception) {
            return Optional.of("Shared storage is unavailable or not writable.");
        }
    }

    /** A storage-related interruption remains visible until an explicit new start/resume. */
    public Optional<String> storageInterruptionReason() {
        return Optional.ofNullable(storageInterruption.get());
    }

    /**
     * Called by the Individual execution service while holding its lifecycle
     * monitor and after verifying that no scientific containers remain.
     */
    public void resetStorageInterruption() {
        if (!activeExecutions.isEmpty()) {
            throw new IllegalStateException("Cannot reset storage interruption while executions are active.");
        }
        storageBlockReason().ifPresent(reason -> {
            throw new IllegalStateException(reason);
        });
        storageInterruption.set(null);
    }

    private void recordStorageStop(ActiveExecution execution, String reason) {
        execution.storageStopReason = reason;
        storageInterruption.compareAndSet(null, reason);
    }

    private void requireStorage(ActiveExecution execution) throws IOException {
        var problem = storageInterruptionReason().or(this::storageBlockReason);
        if (problem.isPresent()) {
            recordStorageStop(execution, problem.get());
            throw new IOException(problem.get());
        }
    }

    private ScheduledExecutorService monitorStorage(ActiveExecution execution, String containerId) {
        ScheduledExecutorService monitor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "insar4sm-storage-monitor");
            thread.setDaemon(true);
            return thread;
        });
        execution.storageMonitoring = true;
        monitor.scheduleWithFixedDelay(() -> {
            if (!execution.storageMonitoring || execution.cancellationRequested) return;
            var problem = storageInterruptionReason().or(this::storageBlockReason);
            if (problem.isEmpty() || !execution.storageMonitoring || execution.cancellationRequested) return;

            // Do not set user cancellation or delete data. Gracefully stop
            // this container, allowing the job service to pause and retain it.
            boolean firstStop = execution.storageStopReason == null;
            recordStorageStop(execution, problem.get());
            if (firstStop) {
                LOGGER.warn("Stopping scientific container because shared storage cannot safely continue.");
            }
            stopContainer(containerId);
        }, 1, 1, TimeUnit.SECONDS);
        return monitor;
    }

    public boolean isDockerAvailable() {

        try {

            dockerClient.pingCmd().exec();

            return true;

        } catch (RuntimeException exception) {

            return false;
        }
    }

    public boolean isImageAvailable() {

        try {

            dockerClient.inspectImageCmd(
                    configuration.getImageReference()
            ).exec();

            return true;

        } catch (RuntimeException exception) {

            return false;
        }
    }

    public boolean isSharedVolumeAvailable() {

        try {

            dockerClient.inspectVolumeCmd(
                    configuration.getSharedVolumeName()
            ).exec();

            return true;

        } catch (RuntimeException exception) {

            return false;
        }
    }

    public String resolveImageId() {

        return dockerClient.inspectImageCmd(
                configuration.getImageReference()
        ).exec().getId();
    }

    public InSAR4SMContainerResult execute(
            List<String> arguments) {

        return execute(
                UUID.randomUUID().toString(),
                arguments,
                null,
                line -> {
                }
        );
    }

    public InSAR4SMContainerResult execute(
            String executionId,
            List<String> arguments,
            Consumer<String> logConsumer) {

        return execute(
                executionId,
                arguments,
                null,
                logConsumer
        );
    }

    public InSAR4SMContainerResult execute(
            String executionId,
            List<String> arguments,
            String pinnedImageId,
            Consumer<String> logConsumer) {

        return executeInternal(executionId, arguments, pinnedImageId,
                logConsumer, null);
    }

    /** Credentials are passed only as one UTF-8 JSON line on stdin. */
    public InSAR4SMContainerResult executeAuthenticated(
            String executionId,
            List<String> arguments,
            String pinnedImageId,
            Consumer<String> logConsumer,
            String nasaUsername,
            String nasaPassword,
            String copernicusApiToken) {

        if (nasaUsername == null || nasaUsername.isBlank()
                || nasaPassword == null || nasaPassword.isBlank()
                || copernicusApiToken == null || copernicusApiToken.isBlank()) {
            throw new IllegalArgumentException("Provider credentials are required.");
        }
        return executeInternal(executionId, arguments, pinnedImageId,
                logConsumer, List.of(nasaUsername, nasaPassword, copernicusApiToken));
    }

    private InSAR4SMContainerResult executeInternal(
            String executionId,
            List<String> arguments,
            String pinnedImageId,
            Consumer<String> logConsumer,
            List<String> credentials) {

        validateExecutionId(executionId);
        validateArguments(arguments);

        Objects.requireNonNull(
                logConsumer,
                "Log consumer is required."
        );

        List<String> safeArguments = List.copyOf(arguments);

        Instant createdAt = Instant.now();

        Instant startedAt = null;

        Instant completedAt;

        String containerId = null;

        String imageId = null;

        String errorMessage = null;

        Long exitCode = null;

        ExecutionStatus status = ExecutionStatus.FAILED;

        String operation = safeArguments.getFirst();
        boolean authenticated = AUTHENTICATED_OPERATIONS.contains(operation);
        if (authenticated != (credentials != null)) {
            throw new IllegalArgumentException(authenticated
                    ? "Use executeAuthenticated for provider operations."
                    : "Credentials are not accepted for this operation.");
        }
        byte[] credentialPayload = null;

        String imageReference =
                configuration.getImageReference();

        String containerName =
                configuration.getContainerNamePrefix()
                        + "-"
                        + executionId
                        + "-"
                        + UUID.randomUUID()
                        .toString()
                        .substring(0, 8);

        StringBuilder standardOutput =
                new StringBuilder();

        StringBuilder standardError =
                new StringBuilder();

        ActiveExecution activeExecution =
                new ActiveExecution();

        if (activeExecutions.putIfAbsent(
                executionId,
                activeExecution
        ) != null) {

            throw new IllegalStateException(
                    "Execution is already active: "
                            + executionId
            );
        }

        boolean interrupted = false;
        ScheduledExecutorService storageMonitor = null;

        try {
            // Fail before creating a container if shared storage cannot safely continue.
            requireStorage(activeExecution);

            if (authenticated) {
                byte[] json = JSON.writeValueAsBytes(Map.of(
                        "nasaUsername", credentials.get(0),
                        "nasaPassword", credentials.get(1),
                        "copernicusApiToken", credentials.get(2)));
                try {
                    credentialPayload = Arrays.copyOf(json, json.length + 1);
                    credentialPayload[json.length] = (byte) '\n';
                } finally {
                    Arrays.fill(json, (byte) 0);
                }
            }

            dockerClient.pingCmd().exec();

            dockerClient.inspectVolumeCmd(
                    configuration.getSharedVolumeName()
            ).exec();

            imageId = pinnedImageId == null
                    || pinnedImageId.isBlank()
                    ? resolveImageId()
                    : dockerClient.inspectImageCmd(
                    pinnedImageId
            ).exec().getId();

            List<String> command = new ArrayList<>(
                    Arrays.asList(
                            configuration.getPythonBaseCommand()
                    )
            );

            command.addAll(safeArguments);

            HostConfig hostConfig =
                    HostConfig.newHostConfig()
                            .withBinds(
                                    new Bind(
                                            configuration
                                                    .getSharedVolumeName(),

                                            new Volume(
                                                    configuration
                                                            .getContainerDataDirectory()
                                            )
                                    )
                            );

            // Processing workers use one logical CPU quota; acquisition has its own budget.
            boolean processingWorker = OFFLINE_OPERATIONS.contains(operation);
            long memoryLimit = processingWorker
                    ? resourceConfiguration.getWorkerMemoryBudgetBytes()
                    : resourceConfiguration.getAcquisitionMemoryReserveBytes();
            double cpuLimit = processingWorker
                    ? 1.0 : resourceConfiguration.getAcquisitionCpuReserve();
            hostConfig.withMemory(memoryLimit)
                    .withMemorySwap(memoryLimit)
                    .withCpuPeriod(100000L)
                    .withCpuQuota(Math.max(1000L, Math.round(cpuLimit * 100000L)));

            if (OFFLINE_OPERATIONS.contains(operation)) {
                hostConfig.withNetworkMode("none");
            }

            if (authenticated) {
                // Provider library diagnostics may contain secrets. Do not persist them
                // in the Docker daemon log. Consume live structured events instead.
                hostConfig.withLogConfig(new LogConfig(LogConfig.LoggingType.NONE));
            }

            if (activeExecution.cancellationRequested) {

                status = ExecutionStatus.CANCELLED;

                errorMessage =
                        "Execution cancelled before container creation.";

            } else {

                containerId = dockerClient
                        .createContainerCmd(imageId)
                        .withName(containerName)
                        .withWorkingDir(
                                configuration
                                        .getContainerWorkingDirectory()
                        )
                        .withHostConfig(hostConfig)
                        .withCmd(command)
                        .withTty(false)
                        .withStdinOpen(authenticated)
                        .withStdInOnce(authenticated)
                        .withAttachStdin(authenticated)
                        .withAttachStdout(true)
                        .withAttachStderr(true)
                        .withLabels(
                                Map.of(
                                        "insar4sm.role",
                                        "execution",

                                        "insar4sm.execution.id",
                                        executionId,

                                        "insar4sm.operation",
                                        operation,

                                        "insar4sm.created-at",
                                        createdAt.toString()
                                )
                        )
                        .exec()
                        .getId();

                activeExecution.containerId =
                        containerId;

                if (activeExecution.cancellationRequested) {

                    status = ExecutionStatus.CANCELLED;

                    errorMessage =
                            "Execution cancelled before container start.";

                } else {

                    LineCollector collector = new LineCollector(
                            standardOutput, standardError, logConsumer, credentials);
                    try (ResultCallback.Adapter<Frame> callback =
                                 new ResultCallback.Adapter<>() {
                                     @Override
                                     public void onNext(Frame frame) {
                                         collector.accept(frame);
                                     }
                                 }) {
                        if (authenticated) {
                            // Attach before start so that early events are not lost.
                            dockerClient.attachContainerCmd(containerId)
                                    .withStdIn(new ByteArrayInputStream(credentialPayload))
                                    .withStdOut(true)
                                    .withStdErr(true)
                                    .withLogs(false)
                                    .withFollowStream(true)
                                    .exec(callback);
                            if (!callback.awaitStarted(30, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("Container attach timed out.");
                            }
                        }

                        if (activeExecution.cancellationRequested) {
                            status = ExecutionStatus.CANCELLED;
                            errorMessage = "Execution cancelled before container start.";
                        } else {
                            requireStorage(activeExecution);
                            dockerClient.startContainerCmd(containerId).exec();
                            startedAt = Instant.now();
                            storageMonitor = monitorStorage(activeExecution, containerId);
                            LOGGER.info("Started InSAR4SM execution {} using image {} at {}",
                                    executionId, imageId, startedAt);

                            if (!authenticated) {
                                dockerClient.logContainerCmd(containerId)
                                        .withStdOut(true).withStdErr(true)
                                        .withFollowStream(true).withTailAll()
                                        .exec(callback);
                            }
                            if (activeExecution.cancellationRequested) {
                                stopContainer(containerId);
                            }
                            exitCode = (long) dockerClient.waitContainerCmd(containerId)
                                    .start().awaitStatusCode();
                            activeExecution.storageMonitoring = false;
                            if (storageMonitor != null) storageMonitor.shutdownNow();
                            if (!callback.awaitCompletion(60, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("Container output did not close.");
                            }
                            collector.finish();
                        }
                    }

                    if (activeExecution.cancellationRequested) {

                        status = ExecutionStatus.CANCELLED;

                        errorMessage =
                                "Execution cancelled.";

                    } else if (activeExecution.storageStopReason != null) {

                        status = ExecutionStatus.FAILED;
                        exitCode = null;
                        errorMessage = activeExecution.storageStopReason;

                    } else if (Long.valueOf(0L).equals(exitCode)) {

                        status = ExecutionStatus.COMPLETED;

                    } else {

                        status = ExecutionStatus.FAILED;

                        errorMessage =
                                "Python process exited with code "
                                        + exitCode + ".";
                    }
                }
            }

        } catch (InterruptedException exception) {

            interrupted = true;

            activeExecution.cancellationRequested = true;

            status = ExecutionStatus.CANCELLED;

            errorMessage =
                    "Execution worker was interrupted.";

        } catch (Exception exception) {

            status = activeExecution.cancellationRequested
                    ? ExecutionStatus.CANCELLED
                    : ExecutionStatus.FAILED;

            errorMessage =
                    "Container execution failed: "
                            + exception.getClass().getSimpleName();

            LOGGER.warn(
                    "InSAR4SM execution {} failed: {}",
                    executionId,
                    exception.getClass().getSimpleName()
            );

        } finally {

            activeExecution.storageMonitoring = false;
            if (storageMonitor != null) storageMonitor.shutdownNow();

            // Also handle a filesystem failure detected between monitoring
            // ticks, and preserve the specific storage reason for orchestration.
            if (status != ExecutionStatus.COMPLETED
                    && !activeExecution.cancellationRequested) {
                storageBlockReason().ifPresent(reason -> recordStorageStop(activeExecution, reason));
                if (activeExecution.storageStopReason != null) {
                    status = ExecutionStatus.FAILED;
                    exitCode = null;
                    errorMessage = activeExecution.storageStopReason;
                }
            }

            if (containerId != null) {

                if (status != ExecutionStatus.COMPLETED) {

                    stopContainer(containerId);
                }

                if (authenticated || configuration
                        .isRemoveContainerAfterCompletion()) {

                    removeContainer(containerId);
                }
            }

            if (credentialPayload != null) {
                Arrays.fill(credentialPayload, (byte) 0);
            }

            activeExecutions.remove(
                    executionId,
                    activeExecution
            );

            if (interrupted) {

                Thread.currentThread().interrupt();
            }
        }

        completedAt = Instant.now();

        LOGGER.info(
                "InSAR4SM execution {} finished "
                        + "with status {} at {}",
                executionId,
                status,
                completedAt
        );

        return new InSAR4SMContainerResult(
                executionId,
                containerId,
                containerName,
                imageReference,
                imageId,
                operation,
                status,
                exitCode,
                createdAt,
                startedAt,
                completedAt,
                standardOutput.toString(),
                standardError.toString(),
                errorMessage
        );
    }

    public boolean cancelExecution(
            String executionId) {

        if (executionId == null) {
            return false;
        }

        ActiveExecution activeExecution =
                activeExecutions.get(executionId);

        if (activeExecution == null) {
            return false;
        }

        activeExecution.cancellationRequested = true;

        String containerId =
                activeExecution.containerId;

        if (containerId != null) {

            stopContainer(containerId);
        }

        return true;
    }

    public boolean isExecutionActive(
            String executionId) {

        return executionId != null
                && activeExecutions.containsKey(executionId);
    }

    public int getActiveExecutionCount() {

        return activeExecutions.size();
    }

    public List<String> getActiveExecutionIds() {

        return List.copyOf(
                activeExecutions.keySet()
        );
    }

    public String getActiveContainerId(
            String executionId) {

        if (executionId == null) {
            return null;
        }

        ActiveExecution activeExecution =
                activeExecutions.get(executionId);

        return activeExecution == null
                ? null
                : activeExecution.containerId;
    }

    /** Docker frames need not correspond to lines or complete UTF-8 characters. */
    private final class LineCollector {
        private final StringBuilder stdout;
        private final StringBuilder stderr;
        private final Consumer<String> consumer;
        private final List<String> credentials;
        private final ByteArrayOutputStream outLine = new ByteArrayOutputStream();
        private final ByteArrayOutputStream errLine = new ByteArrayOutputStream();
        private boolean dropOut;
        private boolean dropErr;

        private LineCollector(StringBuilder stdout, StringBuilder stderr,
                              Consumer<String> consumer, List<String> credentials) {
            this.stdout = stdout;
            this.stderr = stderr;
            this.consumer = consumer;
            this.credentials = credentials;
        }

        synchronized void accept(Frame frame) {
            if (frame == null || frame.getPayload() == null) return;
            boolean error = frame.getStreamType() == StreamType.STDERR;
            ByteArrayOutputStream line = error ? errLine : outLine;
            boolean dropping = error ? dropErr : dropOut;
            for (byte value : frame.getPayload()) {
                if (value == '\n') {
                    if (!dropping) emit(line, error);
                    line.reset();
                    dropping = false;
                } else if (!dropping) {
                    if (line.size() >= MAX_LINE_BYTES) {
                        line.reset();
                        dropping = true;
                    } else {
                        line.write(value);
                    }
                }
            }
            if (error) dropErr = dropping; else dropOut = dropping;
        }

        synchronized void finish() {
            if (!dropOut && outLine.size() > 0) emit(outLine, false);
            if (!dropErr && errLine.size() > 0) emit(errLine, true);
            outLine.reset();
            errLine.reset();
        }

        private void emit(ByteArrayOutputStream line, boolean error) {
            String message = line.toString(StandardCharsets.UTF_8);
            if (message.endsWith("\r")) {
                message = message.substring(0, message.length() - 1);
            }
            if (credentials != null) {
                // Never forward raw provider output; accept only structured CLI events.
                if (error || !message.startsWith(EVENT_PREFIX)) return;
                try {
                    JsonNode tree = JSON.readTree(message.substring(EVENT_PREFIX.length()));
                    if (tree == null || !tree.isObject()
                            || !tree.path("stage").isTextual()
                            || !tree.path("status").isTextual()) return;
                    message = EVENT_PREFIX + JSON.writeValueAsString(redact(tree, credentials));
                } catch (Exception ignored) {
                    return;
                }
            }
            message += "\n";
            appendLimited(error ? stderr : stdout, message);
            try {
                consumer.accept(message);
            } catch (RuntimeException exception) {
                LOGGER.warn("Execution log consumer failed.");
            }
        }
    }

    private static JsonNode redact(JsonNode node, List<String> credentials) {
        if (node.isTextual()) {
            String text = node.textValue();
            for (String secret : credentials) {
                if (text.contains(secret)) text = text.replace(secret, "[REDACTED]");
            }
            return TextNode.valueOf(text);
        }
        if (node.isObject()) {
            ObjectNode result = JSON.createObjectNode();
            node.fields().forEachRemaining(entry -> {
                String key = entry.getKey();
                // Drop credential-bearing fields even if a provider changes its values.
                String normalized = key.toLowerCase(java.util.Locale.ROOT);
                if (normalized.contains("password") || normalized.contains("token")
                        || normalized.contains("username") || normalized.contains("credential")
                        || normalized.contains("authorization") || normalized.contains("cookie")) return;
                result.set(key, redact(entry.getValue(), credentials));
            });
            return result;
        }
        if (node.isArray()) {
            ArrayNode result = JSON.createArrayNode();
            node.forEach(value -> result.add(redact(value, credentials)));
            return result;
        }
        return node;
    }

    private void appendLimited(
            StringBuilder buffer,
            String message) {

        synchronized (buffer) {

            buffer.append(message);

            int excess =
                    buffer.length() - MAX_LOG_CHARACTERS;

            if (excess > 0) {

                buffer.delete(0, excess);
            }
        }
    }

    private void stopContainer(
            String containerId) {

        try {

            var container = dockerClient
                    .inspectContainerCmd(containerId)
                    .exec();

            if (container.getState() != null
                    && Boolean.TRUE.equals(
                    container.getState().getRunning()
            )) {

                dockerClient
                        .stopContainerCmd(containerId)
                        .withTimeout(
                                configuration
                                        .getContainerStopTimeoutSeconds()
                        )
                        .exec();
            }

        } catch (RuntimeException exception) {

            LOGGER.warn(
                    "Could not stop container {}.",
                    containerId
            );
        }
    }

    private void removeContainer(
            String containerId) {

        try {

            dockerClient
                    .removeContainerCmd(containerId)
                    .withForce(true)
                    .withRemoveVolumes(false)
                    .exec();

        } catch (RuntimeException exception) {

            LOGGER.warn(
                    "Could not remove container {}.",
                    containerId
            );
        }
    }

    private void validateExecutionId(
            String executionId) {

        if (executionId == null
                || !executionId.matches(
                "[a-zA-Z0-9][a-zA-Z0-9_-]{0,100}"
        )) {

            throw new IllegalArgumentException(
                    "Invalid execution ID."
            );
        }
    }

    private void validateArguments(
            List<String> arguments) {

        if (arguments == null
                || arguments.isEmpty()) {

            throw new IllegalArgumentException(
                    "Python operation is required."
            );
        }

        for (String argument : arguments) {

            if (argument == null
                    || argument.isBlank()) {

                throw new IllegalArgumentException(
                        "Python arguments cannot be empty."
                );
            }
        }

        if (!ALLOWED_OPERATIONS.contains(
                arguments.getFirst()
        )) {

            throw new IllegalArgumentException(
                    "Unsupported Python operation."
            );
        }

        for (int index = 1; index < arguments.size(); index++) {
            String argument = arguments.get(index);
            if ("--sensor".equals(argument)) {
                if (index + 1 >= arguments.size()
                        || !configuration.getSupportedSensor().equals(arguments.get(index + 1))) {
                    throw new IllegalArgumentException("Only NISAR is supported.");
                }
            } else if (argument.startsWith("--sensor=")
                    && !argument.equals("--sensor=" + configuration.getSupportedSensor())) {
                throw new IllegalArgumentException("Only NISAR is supported.");
            }
        }

        for (String argument : arguments) {

            String normalized =
                    argument.toLowerCase(
                            java.util.Locale.ROOT
                    );

            if (normalized.startsWith("--password")
                    || normalized.startsWith("--username")
                    || normalized.startsWith("--token")
                    || normalized.startsWith("--api-token")
                    || normalized.startsWith("--credentials")
                    || normalized.startsWith("--nasa-password")
                    || normalized.startsWith("--nasa-username")
                    || normalized.startsWith("--copernicus-token")
                    || normalized.startsWith("--copernicus-api-token")) {

                throw new IllegalArgumentException(
                        "Credentials must not be passed "
                                + "as command-line arguments."
                );
            }
        }
    }
}
