package InSAR4SMCore.InSAR4SMExecution.Communication;

import InSAR4SMCore.InSAR4SMExecution.Jobs
        .InSAR4SMExecutionRepository.ProgressUpdate;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;

@Component
public class InSAR4SMPythonEventParser {

    public static final String EVENT_PREFIX =
            "INSAR4SM_EVENT ";

    private static final Set<String> SUPPORTED_STATUSES =
            Set.of(
                    "STARTED",
                    "RUNNING",
                    "REUSED",
                    "WARNING",
                    "COMPLETED",
                    "NO_DATA",
                    "INSUFFICIENT_DATA",
                    "CREDENTIALS_REQUIRED",
                    "AUTHENTICATION_FAILED",
                    "FAILED",
                    "CANCELLED"
            );

    private static final int MAX_EVENT_LENGTH =
            4 * 1024 * 1024;

    private final ObjectMapper objectMapper;

    public InSAR4SMPythonEventParser(
            ObjectMapper objectMapper) {

        this.objectMapper = objectMapper;
    }

    public record PythonEvent(

            String stage,
            String status,
            String executionId,
            String aoiCode,
            String satelliteMission,
            String trackId,
            String provider,

            Instant timestamp,

            Double progressPercent,
            Long downloadedBytes,
            Long totalBytes,
            Double downloadSpeedBytesPerSecond,
            Double elapsedSeconds,

            JsonNode payload

    ) {

        public boolean isStarted() {

            return "STARTED".equals(status);
        }

        public boolean isRunning() {

            return "RUNNING".equals(status);
        }

        public boolean isCompleted() {

            return "COMPLETED".equals(status);
        }

        public boolean isReused() {

            return "REUSED".equals(status);
        }

        public boolean isWarning() {

            return "WARNING".equals(status);
        }

        public boolean isNoData() {

            return "NO_DATA".equals(status);
        }

        public boolean isInsufficientData() {

            return "INSUFFICIENT_DATA".equals(status);
        }

        public boolean isCredentialsRequired() {

            return "CREDENTIALS_REQUIRED".equals(status);
        }

        public boolean isAuthenticationFailed() {

            return "AUTHENTICATION_FAILED".equals(status);
        }

        public boolean isFailed() {

            return "FAILED".equals(status);
        }

        public boolean isCancelled() {

            return "CANCELLED".equals(status);
        }

        public boolean isTerminal() {

            return isCompleted()
                    || isNoData()
                    || isInsufficientData()
                    || isCredentialsRequired()
                    || isAuthenticationFailed()
                    || isFailed()
                    || isCancelled();
        }

        public boolean shouldRecordHistory() {

            return !isRunning();
        }

        public boolean hasMeasuredProgress() {

            return progressPercent != null
                    || downloadedBytes != null
                    || totalBytes != null
                    || downloadSpeedBytesPerSecond != null
                    || elapsedSeconds != null;
        }

        public boolean matchesStage(
                String expectedStage) {

            return expectedStage != null
                    && stage.equalsIgnoreCase(
                    expectedStage
            );
        }

        public boolean matchesExecution(
                String expectedExecutionId) {

            return expectedExecutionId != null
                    && expectedExecutionId.equals(
                    executionId
            );
        }

        public boolean matchesAoi(
                String expectedAoiCode) {

            return expectedAoiCode != null
                    && expectedAoiCode.equals(
                    aoiCode
            );
        }

        public String batchId() {
            return readIdentifier(payload, "batchId");
        }

        public boolean matchesBatch(String expectedBatchId) {
            return expectedBatchId != null && expectedBatchId.equals(batchId());
        }

        public Optional<Boolean> coverageAssessment() {
            if (!isCompleted() || !Set.of("nisar-batch-coverage",
                    "dem-batch-coverage", "era5-batch-coverage").contains(stage)) {
                return Optional.empty();
            }
            JsonNode covered = payload.get("fullyCovered");
            return covered != null && covered.isBoolean()
                    ? Optional.of(covered.booleanValue()) : Optional.empty();
        }

        public ProgressUpdate toProgressUpdate() {

            return new ProgressUpdate(
                    stage,
                    status,
                    trackId,
                    progressPercent,
                    downloadedBytes,
                    totalBytes,
                    downloadSpeedBytesPerSecond,
                    elapsedSeconds,
                    getSafeMessage(),
                    timestamp
            );
        }

        public String getSafeMessage() {

            return switch (status) {

                case "STARTED" ->
                        "Stage started.";

                case "RUNNING" ->
                        "Stage in progress.";

                case "REUSED" ->
                        "Existing data reused.";

                case "WARNING" ->
                        "Stage reported a warning.";

                case "COMPLETED" ->
                        "Stage completed.";

                case "NO_DATA" ->
                        "No compatible data found.";

                case "INSUFFICIENT_DATA" ->
                        "Insufficient available data.";

                case "CREDENTIALS_REQUIRED" ->
                        "Updated provider credentials required.";

                case "AUTHENTICATION_FAILED" ->
                        "Provider authentication failed.";

                case "FAILED" ->
                        "Stage failed.";

                case "CANCELLED" ->
                        "Stage cancelled.";

                default ->
                        "Execution event received.";
            };
        }

        @Override
        public String toString() {

            return "PythonEvent{" +
                    "stage='" + stage + '\'' +
                    ", status='" + status + '\'' +
                    ", timestamp=" + timestamp +
                    ", progressPercent=" + progressPercent +
                    ", downloadedBytes=" + downloadedBytes +
                    ", totalBytes=" + totalBytes +
                    ", elapsedSeconds=" + elapsedSeconds +
                    '}';
        }
    }

    public Optional<PythonEvent> parse(String line) {

        if (line == null
                || line.isBlank()
                || line.length() > MAX_EVENT_LENGTH) {

            return Optional.empty();
        }

        String normalized = line.strip();

        if (!normalized.startsWith(EVENT_PREFIX)) {

            return Optional.empty();
        }

        String json = normalized
                .substring(EVENT_PREFIX.length())
                .strip();

        if (json.isEmpty()) {

            return Optional.empty();
        }

        try {

            JsonNode root =
                    objectMapper.readTree(json);

            if (root == null || !root.isObject()) {

                return Optional.empty();
            }

            String stage = readIdentifier(
                    root,
                    "stage"
            );

            String status = readIdentifier(
                    root,
                    "status"
            );

            if (stage == null || status == null) {

                return Optional.empty();
            }

            status = status.toUpperCase(
                    Locale.ROOT
            );

            if (!SUPPORTED_STATUSES.contains(status)) {

                return Optional.empty();
            }

            Instant timestamp = readTimestamp(
                    root,
                    "timestamp"
            );

            if (timestamp == null) {

                timestamp = Instant.now();
            }

            Double progressPercent =
                    readNonNegativeDouble(
                            root,
                            "progressPercent",
                            "progressPercentage",
                            "percent",
                            "percentage"
                    );

            if (progressPercent != null
                    && progressPercent > 100.0) {

                progressPercent = null;
            }

            Long downloadedBytes =
                    readNonNegativeLong(
                            root,
                            "downloadedBytes",
                            "bytesDownloaded"
                    );

            Long totalBytes =
                    readNonNegativeLong(
                            root,
                            "totalBytes",
                            "bytesTotal"
                    );

            Double downloadSpeed =
                    readNonNegativeDouble(
                            root,
                            "downloadSpeedBytesPerSecond",
                            "speedBytesPerSecond",
                            "bytesPerSecond"
                    );

            Double elapsedSeconds =
                    readNonNegativeDouble(
                            root,
                            "elapsedSeconds"
                    );

            if (downloadedBytes != null
                    && totalBytes != null
                    && downloadedBytes > totalBytes) {

                downloadedBytes = null;
                totalBytes = null;
            }

            if (progressPercent == null
                    && downloadedBytes != null
                    && totalBytes != null
                    && totalBytes > 0) {

                progressPercent =
                        100.0
                                * downloadedBytes
                                / totalBytes;
            }

            return Optional.of(
                    new PythonEvent(

                            stage,

                            status,

                            readIdentifier(
                                    root,
                                    "executionId"
                            ),

                            readIdentifier(
                                    root,
                                    "aoiCode"
                            ),

                            readIdentifier(
                                    root,
                                    "satelliteMission"
                            ),

                            readIdentifier(
                                    root,
                                    "trackId"
                            ),

                            readIdentifier(
                                    root,
                                    "provider"
                            ),

                            timestamp,

                            progressPercent,

                            downloadedBytes,

                            totalBytes,

                            downloadSpeed,

                            elapsedSeconds,

                            root
                    )
            );

        } catch (Exception exception) {

            return Optional.empty();
        }
    }

    public Optional<PythonEvent> findLastEvent(
            String output,
            String stage) {

        if (output == null || output.isBlank()) {

            return Optional.empty();
        }

        PythonEvent latest = null;

        for (String line : output.split("\\R")) {

            Optional<PythonEvent> parsed =
                    parse(line);

            if (parsed.isEmpty()) {

                continue;
            }

            PythonEvent event = parsed.get();

            if (stage == null
                    || event.matchesStage(stage)) {

                latest = event;
            }
        }

        return Optional.ofNullable(latest);
    }

    public Optional<PythonEvent> findTerminalEvent(
            String output,
            String stage) {

        if (output == null || output.isBlank()) {

            return Optional.empty();
        }

        PythonEvent terminal = null;

        for (String line : output.split("\\R")) {

            Optional<PythonEvent> parsed =
                    parse(line);

            if (parsed.isEmpty()) {

                continue;
            }

            PythonEvent event = parsed.get();

            if (!event.isTerminal()) {

                continue;
            }

            if (stage == null
                    || event.matchesStage(stage)) {

                terminal = event;
            }
        }

        return Optional.ofNullable(terminal);
    }

    public Optional<PythonEvent> findCompletedEvent(
            String output,
            String stage) {

        return findTerminalEvent(output, stage)
                .filter(PythonEvent::isCompleted);
    }

    public Optional<PythonEvent> findBatchTerminalEvent(
            String output, String stage, String batchId, String aoiCode) {
        if (stage == null || batchId == null || aoiCode == null) {
            return Optional.empty();
        }
        return findTerminalEvent(output, stage)
                .filter(event -> event.matchesBatch(batchId) && event.matchesAoi(aoiCode));
    }

    public Optional<ProgressUpdate> parseProgress(
            String line) {

        return parse(line)
                .map(PythonEvent::toProgressUpdate);
    }

    private static String readIdentifier(
            JsonNode root,
            String field) {

        JsonNode node = root.get(field);

        if (node == null
                || node.isNull()
                || (!node.isTextual()
                && !node.isIntegralNumber())) {

            return null;
        }

        String value = node.asText().strip();

        if (!value.matches(
                "[A-Za-z0-9][A-Za-z0-9_.-]{0,149}"
        )) {

            return null;
        }

        return value;
    }

    private static Instant readTimestamp(
            JsonNode root,
            String field) {

        JsonNode node = root.get(field);

        if (node == null || !node.isTextual()) {

            return null;
        }

        try {

            return Instant.parse(
                    node.asText()
            );

        } catch (DateTimeParseException exception) {

            return null;
        }
    }

    private static Double readNonNegativeDouble(
            JsonNode root,
            String... fields) {

        for (String field : fields) {

            JsonNode node = root.get(field);

            if (node == null || !node.isNumber()) {

                continue;
            }

            double value = node.doubleValue();

            if (Double.isFinite(value)
                    && value >= 0.0) {

                return value;
            }
        }

        return null;
    }

    private static Long readNonNegativeLong(
            JsonNode root,
            String... fields) {

        for (String field : fields) {

            JsonNode node = root.get(field);

            if (node == null
                    || !node.isIntegralNumber()
                    || !node.canConvertToLong()) {

                continue;
            }

            long value = node.longValue();

            if (value >= 0L) {

                return value;
            }
        }

        return null;
    }
}
