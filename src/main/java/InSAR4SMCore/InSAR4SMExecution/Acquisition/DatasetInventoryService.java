package InSAR4SMCore.InSAR4SMExecution.Acquisition;

import jakarta.annotation.PostConstruct;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.LinkOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

@Service
public class DatasetInventoryService {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(
                    DatasetInventoryService.class
            );

    private final JdbcTemplate jdbcTemplate;

    private final Path sharedDataDirectory;

    public enum DatasetType {

        DEM,
        ERA5_LAND,
        SENTINEL_1,
        NISAR,
        SOILGRIDS_CLAY,
        SOILGRIDS_SAND
    }

    public enum DatasetStatus {

        AVAILABLE,
        INVALID,
        MISSING
    }

    public record GeographicCoverage(
            double minLongitude,
            double minLatitude,
            double maxLongitude,
            double maxLatitude) {

        public GeographicCoverage {

            if (!Double.isFinite(minLongitude)
                    || !Double.isFinite(minLatitude)
                    || !Double.isFinite(maxLongitude)
                    || !Double.isFinite(maxLatitude)
                    || minLongitude < -180
                    || maxLongitude > 180
                    || minLatitude < -90
                    || maxLatitude > 90
                    || minLongitude >= maxLongitude
                    || minLatitude >= maxLatitude) {

                throw new IllegalArgumentException(
                        "Invalid geographic coverage."
                );
            }
        }

        public boolean contains(
                GeographicCoverage requiredCoverage) {

            Objects.requireNonNull(requiredCoverage);

            return minLongitude
                    <= requiredCoverage.minLongitude()

                    && minLatitude
                    <= requiredCoverage.minLatitude()

                    && maxLongitude
                    >= requiredCoverage.maxLongitude()

                    && maxLatitude
                    >= requiredCoverage.maxLatitude();
        }
    }

    public record DatasetRegistration(
            DatasetType datasetType,
            String datasetKey,
            String source,
            String relativePath,
            String originatingAoiCode,
            String compatibilityKey,
            String trackId,
            String polarization,
            String productVersion,
            GeographicCoverage coverage,
            Instant acquisitionStart,
            Instant acquisitionEnd,
            Instant downloadedAt,
            Instant validatedAt,
            Long sizeBytes,
            String checksum) {
    }

    public record DatasetRecord(
            UUID id,
            DatasetType datasetType,
            String datasetKey,
            String source,
            String relativePath,
            String originatingAoiCode,
            String compatibilityKey,
            String trackId,
            String polarization,
            String productVersion,
            GeographicCoverage coverage,
            Instant acquisitionStart,
            Instant acquisitionEnd,
            Instant downloadedAt,
            Instant validatedAt,
            Instant registeredAt,
            Instant updatedAt,
            Instant lastReusedAt,
            long reuseCount,
            Long sizeBytes,
            String checksum,
            DatasetStatus status) {
    }

    public record DatasetRequirement(
            DatasetType datasetType,
            String compatibilityKey,
            GeographicCoverage requiredCoverage,
            Instant requiredStart,
            Instant requiredEnd) {

        public DatasetRequirement {

            Objects.requireNonNull(datasetType);

            Objects.requireNonNull(requiredCoverage);

            if (compatibilityKey == null
                    || compatibilityKey.isBlank()) {

                throw new IllegalArgumentException(
                        "Dataset compatibility key is required."
                );
            }

            if ((requiredStart == null)
                    != (requiredEnd == null)) {

                throw new IllegalArgumentException(
                        "Both required timestamps must be provided."
                );
            }

            if (requiredStart != null
                    && requiredStart.isAfter(requiredEnd)) {

                throw new IllegalArgumentException(
                        "Invalid required dataset period."
                );
            }

            if (requiresAcquisitionDates(datasetType)
                    && requiredStart == null) {

                throw new IllegalArgumentException(
                        "Acquisition timestamps are required."
                );
            }
        }
    }

    @FunctionalInterface
    public interface DatasetValidator {

        boolean validate(
                DatasetRecord dataset,
                Path localPath,
                DatasetRequirement requirement
        ) throws Exception;
    }

    public DatasetInventoryService(
            JdbcTemplate jdbcTemplate,

            @Value("${insar4sm.execution.management-data-directory:/app/data}")
            String sharedDataDirectory) {

        this.jdbcTemplate = jdbcTemplate;

        this.sharedDataDirectory =
                Path.of(sharedDataDirectory)
                        .toAbsolutePath()
                        .normalize();
    }

    @PostConstruct
    public void initializeInventory() {

        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS dataset_inventory (

                    id UUID PRIMARY KEY,

                    dataset_type VARCHAR(40) NOT NULL,

                    dataset_key TEXT NOT NULL,

                    source TEXT NOT NULL,

                    relative_path TEXT NOT NULL,

                    originating_aoi_code VARCHAR(100),

                    compatibility_key TEXT NOT NULL,

                    track_id VARCHAR(150),

                    polarization VARCHAR(40),

                    product_version VARCHAR(150),

                    min_longitude DOUBLE PRECISION NOT NULL,

                    min_latitude DOUBLE PRECISION NOT NULL,

                    max_longitude DOUBLE PRECISION NOT NULL,

                    max_latitude DOUBLE PRECISION NOT NULL,

                    acquisition_start TIMESTAMP WITH TIME ZONE,

                    acquisition_end TIMESTAMP WITH TIME ZONE,

                    downloaded_at TIMESTAMP WITH TIME ZONE,

                    validated_at TIMESTAMP WITH TIME ZONE,

                    registered_at TIMESTAMP WITH TIME ZONE NOT NULL,

                    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,

                    last_reused_at TIMESTAMP WITH TIME ZONE,

                    reuse_count BIGINT NOT NULL DEFAULT 0,

                    size_bytes BIGINT,

                    checksum TEXT,

                    status VARCHAR(30) NOT NULL,

                    UNIQUE (dataset_type, dataset_key),

                    CHECK (reuse_count >= 0),

                    CHECK (
                        size_bytes IS NULL
                        OR size_bytes >= 0
                    ),

                    CHECK (
                        status IN (
                            'AVAILABLE',
                            'INVALID',
                            'MISSING'
                        )
                    )
                )
                """);

        jdbcTemplate.execute("""
                CREATE INDEX IF NOT EXISTS
                    idx_dataset_inventory_compatibility

                ON dataset_inventory (
                    dataset_type,
                    status,
                    compatibility_key
                )
                """);

        jdbcTemplate.execute("""
                CREATE INDEX IF NOT EXISTS
                    idx_dataset_inventory_acquisition_dates

                ON dataset_inventory (
                    acquisition_start,
                    acquisition_end
                )
                """);

        jdbcTemplate.execute("""
                CREATE INDEX IF NOT EXISTS
                    idx_dataset_inventory_aoi

                ON dataset_inventory (
                    originating_aoi_code
                )
                """);

        LOGGER.info(
                "Dataset inventory initialized at {}.",
                Instant.now()
        );
    }

    public DatasetRecord registerDataset(
            DatasetRegistration registration) {

        validateRegistration(registration);

        Path datasetPath =
                resolveDatasetPath(
                        registration.relativePath()
                );

        String canonicalPath = sharedDataDirectory.relativize(datasetPath)
                .toString().replace('\\', '/');
        if (!canonicalPath.equals(registration.relativePath())) {
            throw new IllegalArgumentException("Dataset path must be canonical.");
        }

        verifyIntegrity(datasetPath, registration.sizeBytes(), registration.checksum());

        GeographicCoverage coverage =
                registration.coverage();

        Instant now = Instant.now();

        UUID proposedId = UUID.randomUUID();

        UUID datasetId = jdbcTemplate.queryForObject("""
                INSERT INTO dataset_inventory (

                    id,
                    dataset_type,
                    dataset_key,
                    source,
                    relative_path,
                    originating_aoi_code,
                    compatibility_key,
                    track_id,
                    polarization,
                    product_version,
                    min_longitude,
                    min_latitude,
                    max_longitude,
                    max_latitude,
                    acquisition_start,
                    acquisition_end,
                    downloaded_at,
                    validated_at,
                    registered_at,
                    updated_at,
                    size_bytes,
                    checksum,
                    status

                ) VALUES (

                    ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?

                )

                ON CONFLICT (
                    dataset_type,
                    dataset_key
                )

                DO UPDATE SET

                    source = EXCLUDED.source,

                    relative_path = EXCLUDED.relative_path,

                    originating_aoi_code = COALESCE(
                        dataset_inventory.originating_aoi_code,
                        EXCLUDED.originating_aoi_code
                    ),

                    compatibility_key =
                        EXCLUDED.compatibility_key,

                    track_id = EXCLUDED.track_id,

                    polarization = EXCLUDED.polarization,

                    product_version =
                        EXCLUDED.product_version,

                    min_longitude = EXCLUDED.min_longitude,

                    min_latitude = EXCLUDED.min_latitude,

                    max_longitude = EXCLUDED.max_longitude,

                    max_latitude = EXCLUDED.max_latitude,

                    acquisition_start =
                        EXCLUDED.acquisition_start,

                    acquisition_end =
                        EXCLUDED.acquisition_end,

                    downloaded_at = COALESCE(
                        EXCLUDED.downloaded_at,
                        dataset_inventory.downloaded_at
                    ),

                    validated_at = EXCLUDED.validated_at,

                    updated_at = EXCLUDED.updated_at,

                    size_bytes = EXCLUDED.size_bytes,

                    checksum = EXCLUDED.checksum,

                    status = EXCLUDED.status

                RETURNING id

                """,

                UUID.class,

                proposedId,

                registration.datasetType().name(),

                registration.datasetKey(),

                registration.source(),

                registration.relativePath(),

                registration.originatingAoiCode(),

                registration.compatibilityKey(),

                registration.trackId(),

                registration.polarization(),

                registration.productVersion(),

                coverage.minLongitude(),

                coverage.minLatitude(),

                coverage.maxLongitude(),

                coverage.maxLatitude(),

                toTimestamp(
                        registration.acquisitionStart()
                ),

                toTimestamp(
                        registration.acquisitionEnd()
                ),

                toTimestamp(
                        registration.downloadedAt()
                ),

                toTimestamp(
                        registration.validatedAt()
                ),

                toTimestamp(now),

                toTimestamp(now),

                registration.sizeBytes(),

                normalizeChecksum(registration.checksum()),

                DatasetStatus.AVAILABLE.name()
        );

        LOGGER.info(
                "Dataset {} of type {} registered at {}.",
                datasetId,
                registration.datasetType(),
                now
        );

        return findById(datasetId)
                .orElseThrow(() ->
                        new IllegalStateException(
                                "Registered dataset not found."
                        )
                );
    }

    public Optional<DatasetRecord> findById(
            UUID datasetId) {

        Objects.requireNonNull(datasetId);

        return jdbcTemplate.query("""
                SELECT *

                FROM dataset_inventory

                WHERE id = ?
                """,

                DATASET_ROW_MAPPER,

                datasetId

        ).stream().findFirst();
    }

    public Optional<DatasetRecord> findByDatasetKey(
            DatasetType datasetType,
            String datasetKey) {

        Objects.requireNonNull(datasetType);

        requireText(
                datasetKey,
                "Dataset key"
        );

        return jdbcTemplate.query("""
                SELECT *

                FROM dataset_inventory

                WHERE dataset_type = ?

                AND dataset_key = ?
                """,

                DATASET_ROW_MAPPER,

                datasetType.name(),

                datasetKey

        ).stream().findFirst();
    }

    public List<DatasetRecord> findByAoiCode(
            String aoiCode) {

        requireText(
                aoiCode,
                "AOI code"
        );

        return jdbcTemplate.query("""
                SELECT *

                FROM dataset_inventory

                WHERE originating_aoi_code = ?

                ORDER BY registered_at DESC
                """,

                DATASET_ROW_MAPPER,

                aoiCode
        );
    }

    public List<DatasetRecord> findByType(
            DatasetType datasetType) {

        Objects.requireNonNull(datasetType);

        return jdbcTemplate.query("""
                SELECT *

                FROM dataset_inventory

                WHERE dataset_type = ?

                ORDER BY registered_at DESC
                """,

                DATASET_ROW_MAPPER,

                datasetType.name()
        );
    }

    public List<DatasetRecord> findCandidates(
            DatasetRequirement requirement) {

        Objects.requireNonNull(requirement);

        if (requirement.datasetType() == DatasetType.SENTINEL_1) {
            return List.of();
        }

        GeographicCoverage coverage =
                requirement.requiredCoverage();

        List<DatasetRecord> candidates =
                jdbcTemplate.query("""
                        SELECT *

                        FROM dataset_inventory

                        WHERE dataset_type = ?

                        AND status = 'AVAILABLE'

                        AND compatibility_key = ?

                        AND NOT (
                            split_part(relative_path, '/', 1) IN ('dem', 'era5', 'sar')
                            AND split_part(relative_path, '/', 2) = 'batches'
                        )
                        AND NOT (
                            split_part(relative_path, '/', 1) = 'sar'
                            AND split_part(relative_path, '/', 3) = 'NISAR'
                            AND position('_batch_' in split_part(relative_path, '/', 4)) > 0
                        )

                        AND min_longitude <= ?

                        AND min_latitude <= ?

                        AND max_longitude >= ?

                        AND max_latitude >= ?

                        ORDER BY validated_at DESC NULLS LAST
                        """,

                        DATASET_ROW_MAPPER,

                        requirement.datasetType().name(),

                        requirement.compatibilityKey(),

                        coverage.minLongitude(),

                        coverage.minLatitude(),

                        coverage.maxLongitude(),

                        coverage.maxLatitude()
                );

        return candidates.stream()
                .filter(dataset ->
                        hasRequiredTemporalCoverage(
                                dataset,
                                requirement
                        )
                )
                .toList();
    }

    public Optional<DatasetRecord> findReusableDataset(
            DatasetRequirement requirement,
            DatasetValidator validator) {

        Objects.requireNonNull(requirement);

        Objects.requireNonNull(
                validator,
                "Scientific dataset validator is required."
        );

        List<DatasetRecord> candidates =
                findCandidates(requirement);

        for (DatasetRecord candidate : candidates) {

            if (Thread.currentThread().isInterrupted()) {

                return Optional.empty();
            }

            try {

                Path datasetPath =
                        resolveDatasetPath(
                                candidate.relativePath()
                        );

                if (!Files.exists(datasetPath)) {

                    markMissing(candidate.id());

                    continue;
                }

                try {
                    verifyIntegrity(datasetPath, candidate.sizeBytes(), candidate.checksum());
                } catch (IllegalArgumentException exception) {
                    markInvalid(candidate.id());
                    continue;
                }

                boolean valid =
                        validator.validate(
                                candidate,
                                datasetPath,
                                requirement
                        );

                if (!valid) {

                    continue;
                }

                verifyIntegrity(datasetPath, candidate.sizeBytes(), candidate.checksum());
                markValidated(candidate.id());

                Optional<DatasetRecord> current = findById(candidate.id())
                        .filter(dataset -> dataset.status() == DatasetStatus.AVAILABLE
                                && Objects.equals(dataset.checksum(), candidate.checksum())
                                && Objects.equals(dataset.relativePath(), candidate.relativePath())
                                && Objects.equals(dataset.sizeBytes(), candidate.sizeBytes()));
                if (current.isPresent()) {
                    return current;
                }

            } catch (InterruptedException exception) {

                Thread.currentThread().interrupt();

                return Optional.empty();

            } catch (Exception exception) {

                LOGGER.warn(
                        "Dataset {} could not be validated "
                                + "at {}: {}",
                        candidate.id(),
                        Instant.now(),
                        exception.getClass().getSimpleName()
                );
            }
        }

        return Optional.empty();
    }

    public void recordReuse(UUID datasetId) {

        Objects.requireNonNull(datasetId);

        Instant now = Instant.now();

        int updatedRows = jdbcTemplate.update("""
                UPDATE dataset_inventory

                SET last_reused_at = ?,

                    reuse_count = reuse_count + 1,

                    updated_at = ?

                WHERE id = ?

                AND status = 'AVAILABLE'
                """,

                toTimestamp(now),

                toTimestamp(now),

                datasetId
        );

        if (updatedRows == 0) {

            throw new IllegalStateException(
                    "Dataset is not available for reuse."
            );
        }

        LOGGER.info(
                "Dataset {} reused at {}.",
                datasetId,
                now
        );
    }

    public void markValidated(UUID datasetId) {

        Objects.requireNonNull(datasetId);

        Instant now = Instant.now();

        jdbcTemplate.update("""
                UPDATE dataset_inventory

                SET validated_at = ?,

                    updated_at = ?

                WHERE id = ?

                AND status = 'AVAILABLE'
                """,

                toTimestamp(now),

                toTimestamp(now),

                datasetId
        );
    }

    public void markInvalid(UUID datasetId) {

        updateStatus(
                datasetId,
                DatasetStatus.INVALID
        );
    }

    public void markMissing(UUID datasetId) {

        updateStatus(
                datasetId,
                DatasetStatus.MISSING
        );
    }

    public long countDatasets() {

        Long count = jdbcTemplate.queryForObject("""
                SELECT COUNT(*)

                FROM dataset_inventory
                """,

                Long.class
        );

        return count == null ? 0L : count;
    }

    public long countAvailableDatasets(
            DatasetType datasetType) {

        Objects.requireNonNull(datasetType);

        Long count = jdbcTemplate.queryForObject("""
                SELECT COUNT(*)

                FROM dataset_inventory

                WHERE dataset_type = ?

                AND status = 'AVAILABLE'
                """,

                Long.class,

                datasetType.name()
        );

        return count == null ? 0L : count;
    }

    public long getTotalReuseCount() {

        Long count = jdbcTemplate.queryForObject("""
                SELECT COALESCE(SUM(reuse_count), 0)

                FROM dataset_inventory
                """,

                Long.class
        );

        return count == null ? 0L : count;
    }

    public long getTotalRegisteredSizeBytes() {

        Long size = jdbcTemplate.queryForObject("""
                SELECT COALESCE(SUM(size_bytes), 0)

                FROM dataset_inventory

                WHERE status = 'AVAILABLE'
                """,

                Long.class
        );

        return size == null ? 0L : size;
    }

    public Path resolveDatasetPath(
            String relativePath) {

        requireText(
                relativePath,
                "Dataset relative path"
        );

        Path suppliedPath =
                Path.of(relativePath);

        if (suppliedPath.isAbsolute()) {

            throw new IllegalArgumentException(
                    "Dataset path must be relative "
                            + "to shared storage."
            );
        }

        Path resolvedPath =
                sharedDataDirectory
                        .resolve(suppliedPath)
                        .normalize();

        if (!resolvedPath.startsWith(
                sharedDataDirectory)

                || resolvedPath.equals(
                sharedDataDirectory)) {

            throw new IllegalArgumentException(
                    "Dataset path is outside shared storage."
            );
        }

        try {

            Path realRoot =
                    sharedDataDirectory.toRealPath();
            // The cleanup service uses the same canonical storage root and
            // refuses symbolic directories. A lexical batch path must never
            // resolve to another batch through a symbolic link.
            if (!Files.isDirectory(sharedDataDirectory, LinkOption.NOFOLLOW_LINKS)
                    || !realRoot.equals(sharedDataDirectory)) {
                throw new IllegalStateException("Shared storage root is not a real directory.");
            }
            Path component = sharedDataDirectory;
            for (Path part : sharedDataDirectory.relativize(resolvedPath)) {
                component = component.resolve(part);
                if (Files.isSymbolicLink(component)) {
                    throw new IllegalArgumentException("Symbolic dataset links are forbidden.");
                }
            }

            Path existingPath = resolvedPath;

            while (existingPath != null
                    && !Files.exists(existingPath)) {

                existingPath =
                        existingPath.getParent();
            }

            if (existingPath == null
                    || !existingPath.toRealPath()
                    .startsWith(realRoot)) {

                throw new IllegalArgumentException(
                        "Dataset path escapes shared storage."
                );
            }

            return resolvedPath;

        } catch (IOException exception) {

            throw new IllegalStateException(
                    "Could not resolve shared dataset path.",
                    exception
            );
        }
    }

    /** Register a validated Python artifact using explicit scientific metadata. */
    public DatasetRecord registerArtifact(
            DatasetType type, String source, String compatibilityKey,
            String aoiCode, String trackId, String polarization,
            String productVersion, GeographicCoverage coverage,
            Instant acquisitionStart, Instant acquisitionEnd,
            Instant downloadedAt, Instant validatedAt,
            String relativePath, long sizeBytes, String sha256) {

        String checksum = normalizeChecksum(sha256);
        Path path = resolveDatasetPath(relativePath);
        String normalized = sharedDataDirectory.relativize(path)
                .toString().replace('\\', '/');
        // Include content identity and path; a replacement is a new artifact.
        String datasetKey = normalized + "#sha256=" + checksum;
        return registerDataset(new DatasetRegistration(
                type, datasetKey, source, normalized, aoiCode,
                compatibilityKey, trackId, polarization, productVersion,
                coverage, acquisitionStart, acquisitionEnd, downloadedAt,
                validatedAt, sizeBytes, checksum));
    }

    /** Exact descriptor for the Python processing and dry-search manifests. */
    public DryAcquisitionSearchService.InputDescriptor toInputDescriptor(
            DatasetRecord dataset) {
        Objects.requireNonNull(dataset);
        DatasetRecord current = findById(dataset.id())
                .orElseThrow(() -> new IllegalStateException("Dataset not found."));
        if (current.status() != DatasetStatus.AVAILABLE
                || dataset.status() != DatasetStatus.AVAILABLE
                || !Objects.equals(current.relativePath(), dataset.relativePath())
                || !Objects.equals(current.sizeBytes(), dataset.sizeBytes())
                || !Objects.equals(current.checksum(), dataset.checksum())) {
            throw new IllegalStateException("Dataset is not available or has changed.");
        }
        Path path = resolveDatasetPath(dataset.relativePath());
        verifyIntegrity(path, dataset.sizeBytes(), dataset.checksum());
        String relative = sharedDataDirectory.relativize(path)
                .toString().replace('\\', '/');
        return new DryAcquisitionSearchService.InputDescriptor(
                "/data/" + relative, normalizeChecksum(dataset.checksum()),
                dataset.sizeBytes());
    }


    public DatasetRecord registerBatchArtifact(
            UUID batchId, DatasetType type, String source, String compatibilityKey,
            String aoiCode, String trackId, String polarization,
            String productVersion, GeographicCoverage coverage,
            Instant acquisitionStart, Instant acquisitionEnd,
            Instant downloadedAt, Instant validatedAt,
            String relativePath, long sizeBytes, String sha256) {

        Objects.requireNonNull(batchId, "Batch ID is required.");
        Objects.requireNonNull(type, "Dataset type is required.");
        requireText(compatibilityKey, "Dataset compatibility key");

        Path path = resolveDatasetPath(relativePath);
        String normalized = sharedDataDirectory.relativize(path)
                .toString().replace('\\', '/');

        if (!isBatchArtifactPath(batchId, type, normalized)) {
            throw new IllegalArgumentException("Dataset does not belong to the active batch.");
        }

        return registerArtifact(type, source,
                "batch:" + batchId + ":" + compatibilityKey,
                aoiCode, trackId, polarization, productVersion, coverage,
                acquisitionStart, acquisitionEnd, downloadedAt, validatedAt,
                normalized, sizeBytes, sha256);
    }

    // Match the exact SAR workspace grammar used by DataCleanupService.
    private static final String AOI_DIRECTORY_PATTERN = "AOI-[0-9]+-[0-9]+";
    private static final String NISAR_WORKSPACE_PREFIX_PATTERN =
            "[0-9]{8}T[0-9]{6}_[0-9]{8}T[0-9]{6}_m[0-9]+_n[0-9]+_batch_";

    private static String nisarWorkspacePattern(UUID batchId) {
        return NISAR_WORKSPACE_PREFIX_PATTERN
                + Objects.requireNonNull(batchId, "Batch ID is required.");
    }

    public boolean isBatchArtifactPath(
            UUID batchId, DatasetType type, String relativePath) {

        Objects.requireNonNull(batchId, "Batch ID is required.");
        Objects.requireNonNull(type, "Dataset type is required.");
        Path path = resolveDatasetPath(relativePath);
        Path relative = sharedDataDirectory.relativize(path);
        String canonical = relative.toString().replace('\\', '/');
        if (!canonical.equals(relativePath)) return false;
        String id = batchId.toString();

        return switch (type) {
            case DEM -> relative.startsWith(Path.of("dem", "batches", id))
                    && relative.getNameCount() > 3;
            case ERA5_LAND -> relative.startsWith(Path.of("era5", "batches", id))
                    && relative.getNameCount() > 3;
            case NISAR -> (relative.startsWith(Path.of("sar", "batches", id))
                    && relative.getNameCount() > 3)
                    || (relative.getNameCount() == 5
                    && "sar".equals(relative.getName(0).toString())
                    && relative.getName(1).toString().matches(AOI_DIRECTORY_PATTERN)
                    && "NISAR".equals(relative.getName(2).toString())
                    && relative.getName(3).toString().matches(nisarWorkspacePattern(batchId)));
            default -> false;
        };
    }

    // Only canonical paths in the exact batch namespace are eligible for
    // batch inventory changes; never match a UUID embedded elsewhere.
    private static final String BATCH_DATASET_CONDITION = """
            (
                position('//' in relative_path) = 0
                AND position(chr(92) in relative_path) = 0
                AND right(relative_path, 1) <> '/'
                AND relative_path !~ '(^|/)[.][.]?(/|$)'
                AND (
                    (dataset_type = 'DEM' AND relative_path LIKE ?)
                    OR (dataset_type = 'ERA5_LAND' AND relative_path LIKE ?)
                    OR (dataset_type = 'NISAR' AND relative_path LIKE ?)
                    OR (dataset_type = 'NISAR' AND relative_path ~ ?)
                )
            )
            """;

    private static Object[] batchPathParameters(UUID batchId) {
        String id = Objects.requireNonNull(batchId, "Batch ID is required.").toString();
        return new Object[]{
                "dem/batches/" + id + "/%",
                "era5/batches/" + id + "/%",
                "sar/batches/" + id + "/%",
                "^sar/" + AOI_DIRECTORY_PATTERN + "/NISAR/"
                        + nisarWorkspacePattern(batchId) + "/[^/]+$"
        };
    }

    public List<DatasetRecord> findBatchDatasets(UUID batchId) {
        return jdbcTemplate.query(
                "SELECT * FROM dataset_inventory WHERE " + BATCH_DATASET_CONDITION
                        + " ORDER BY registered_at DESC",
                DATASET_ROW_MAPPER, batchPathParameters(batchId));
    }

    public List<DatasetRecord> findAvailableBatchDatasets(UUID batchId) {
        return jdbcTemplate.query(
                "SELECT * FROM dataset_inventory WHERE status = 'AVAILABLE' AND "
                        + BATCH_DATASET_CONDITION + " ORDER BY registered_at DESC",
                DATASET_ROW_MAPPER, batchPathParameters(batchId));
    }

    public DryAcquisitionSearchService.InputDescriptor toBatchInputDescriptor(
            UUID batchId, DatasetRecord dataset) {

        Objects.requireNonNull(dataset, "Dataset is required.");
        DatasetRecord current = findById(dataset.id())
                .orElseThrow(() -> new IllegalStateException("Dataset not found."));

        if (current.datasetType() != dataset.datasetType()
                || !Objects.equals(current.relativePath(), dataset.relativePath())
                || !Objects.equals(current.checksum(), dataset.checksum())
                || !Objects.equals(current.sizeBytes(), dataset.sizeBytes())) {
            throw new IllegalStateException("Dataset metadata changed; reload inventory record.");
        }
        if (!isBatchArtifactPath(batchId, current.datasetType(), current.relativePath())) {
            throw new IllegalArgumentException("Dataset does not belong to the active batch.");
        }
        return toInputDescriptor(current);
    }

    public int markBatchUnavailable(UUID batchId) {
        Object[] paths = batchPathParameters(batchId);
        return jdbcTemplate.update(
                "UPDATE dataset_inventory SET status = 'INVALID', updated_at = CURRENT_TIMESTAMP "
                        + "WHERE status = 'AVAILABLE' AND " + BATCH_DATASET_CONDITION,
                paths);
    }

    /**
     * Mark only records whose own paths have been verified absent. The
     * scheduler/management service must already have excluded active work for
     * this batch. Row locks keep existing inventory records stable during
     * verification; exact IDs prevent a concurrent unverified registration
     * from being swept into a broad UPDATE.
     */
    @Transactional
    public int markBatchMissing(UUID batchId) {
        List<DatasetRecord> records = jdbcTemplate.query(
                "SELECT * FROM dataset_inventory WHERE " + BATCH_DATASET_CONDITION
                        + " ORDER BY id FOR UPDATE",
                DATASET_ROW_MAPPER, batchPathParameters(batchId));
        List<UUID> verifiedIds = new ArrayList<>();
        for (DatasetRecord dataset : records) {
            if (!isBatchArtifactPath(batchId, dataset.datasetType(), dataset.relativePath())) {
                throw new IllegalStateException("Inventory path does not belong to the batch.");
            }
            Path path = resolveDatasetPath(dataset.relativePath());
            if (!Files.notExists(path, LinkOption.NOFOLLOW_LINKS)) {
                throw new IllegalStateException("Batch artifact has not been confirmed deleted.");
            }
            if (dataset.status() != DatasetStatus.MISSING) verifiedIds.add(dataset.id());
        }

        int marked = 0;
        // Update verified IDs only, in small batches to bound SQL parameters.
        for (int offset = 0; offset < verifiedIds.size(); offset += 500) {
            var ids = verifiedIds.subList(offset, Math.min(offset + 500, verifiedIds.size()));
            String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
            int updated = jdbcTemplate.update(
                    "UPDATE dataset_inventory SET status = 'MISSING', updated_at = CURRENT_TIMESTAMP "
                            + "WHERE status <> 'MISSING' AND id IN (" + placeholders + ")",
                    ids.toArray());
            if (updated != ids.size()) {
                throw new IllegalStateException("Batch inventory changed during deletion verification.");
            }
            marked = Math.addExact(marked, updated);
        }
        return marked;
    }

    public static String normalizeChecksum(String checksum) {
        if (checksum == null) {
            throw new IllegalArgumentException("SHA-256 checksum is required.");
        }
        String normalized = checksum.trim().toLowerCase(java.util.Locale.ROOT);
        if (normalized.startsWith("sha256:")) {
            normalized = normalized.substring(7);
        }
        if (!normalized.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Invalid SHA-256 checksum.");
        }
        return normalized;
    }

    private void verifyIntegrity(Path path, Long size, String checksum) {
        String expected = normalizeChecksum(checksum);
        if (size == null || size <= 0) {
            throw new IllegalArgumentException("Positive dataset size is required.");
        }
        try {
            // Reject symbolic links in the dataset path itself.
            Path current = sharedDataDirectory;
            for (Path component : sharedDataDirectory.relativize(path)) {
                current = current.resolve(component);
                if (Files.isSymbolicLink(current)) {
                    throw new IllegalArgumentException("Symbolic dataset links are forbidden.");
                }
            }
            BasicFileAttributes before = Files.readAttributes(path,
                    BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (!before.isRegularFile() || before.size() != size) {
                throw new IllegalArgumentException("Dataset size or type mismatch.");
            }
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            try (InputStream input = Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS)) {
                byte[] buffer = new byte[1024 * 1024];
                int count;
                while ((count = input.read(buffer)) != -1) {
                    if (Thread.currentThread().isInterrupted()) {
                        throw new IllegalStateException("Dataset validation interrupted.");
                    }
                    digest.update(buffer, 0, count);
                }
            }
            BasicFileAttributes after = Files.readAttributes(path,
                    BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (!after.isRegularFile() || before.size() != after.size()
                    || !before.lastModifiedTime().equals(after.lastModifiedTime())
                    || !Objects.equals(before.fileKey(), after.fileKey())) {
                throw new IllegalArgumentException("Dataset changed during validation.");
            }
            if (!HexFormat.of().formatHex(digest.digest()).equals(expected)) {
                throw new IllegalArgumentException("Dataset checksum mismatch.");
            }
        } catch (IOException | NoSuchAlgorithmException exception) {
            throw new IllegalStateException("Could not verify dataset integrity.", exception);
        }
    }

    private boolean hasRequiredTemporalCoverage(
            DatasetRecord dataset,
            DatasetRequirement requirement) {

        if (requirement.requiredStart() == null
                && requirement.requiredEnd() == null) {

            return true;
        }

        if (dataset.acquisitionStart() == null
                || dataset.acquisitionEnd() == null) {

            return false;
        }

        return !dataset.acquisitionStart()
                .isAfter(
                        requirement.requiredStart()
                )

                && !dataset.acquisitionEnd()
                .isBefore(
                        requirement.requiredEnd()
                );
    }

    private void updateStatus(
            UUID datasetId,
            DatasetStatus status) {

        Objects.requireNonNull(datasetId);

        Objects.requireNonNull(status);

        Instant now = Instant.now();

        jdbcTemplate.update("""
                UPDATE dataset_inventory

                SET status = ?,

                    updated_at = ?

                WHERE id = ?
                """,

                status.name(),

                toTimestamp(now),

                datasetId
        );

        LOGGER.info(
                "Dataset {} marked as {} at {}.",
                datasetId,
                status,
                now
        );
    }

    private void validateRegistration(
            DatasetRegistration registration) {

        Objects.requireNonNull(registration);

        Objects.requireNonNull(
                registration.datasetType()
        );

        if (registration.datasetType() == DatasetType.SENTINEL_1) {
            throw new IllegalArgumentException("Only NISAR SAR datasets are supported.");
        }

        Objects.requireNonNull(
                registration.coverage()
        );

        requireText(
                registration.datasetKey(),
                "Dataset key"
        );

        requireText(
                registration.source(),
                "Dataset source"
        );

        requireText(
                registration.relativePath(),
                "Dataset relative path"
        );

        requireText(
                registration.compatibilityKey(),
                "Dataset compatibility key"
        );

        if ((registration.acquisitionStart() == null)
                != (registration.acquisitionEnd() == null)) {

            throw new IllegalArgumentException(
                    "Both acquisition timestamps must be provided."
            );
        }

        if (requiresAcquisitionDates(
                registration.datasetType())

                && registration.acquisitionStart() == null) {

            throw new IllegalArgumentException(
                    "Acquisition timestamps are required "
                            + "for temporal datasets."
            );
        }

        if (registration.acquisitionStart() != null
                && registration.acquisitionEnd() != null

                && registration.acquisitionStart()
                .isAfter(
                        registration.acquisitionEnd()
                )) {

            throw new IllegalArgumentException(
                    "Invalid acquisition period."
            );
        }

        if (registration.sizeBytes() == null
                || registration.sizeBytes() <= 0) {

            throw new IllegalArgumentException(
                    "Positive dataset size is required."
            );
        }

        normalizeChecksum(registration.checksum());

        if (registration.validatedAt() == null) {

            throw new IllegalArgumentException(
                    "Dataset validation timestamp is required."
            );
        }

        Instant now = Instant.now();

        if (registration.validatedAt().isAfter(now)

                || (registration.downloadedAt() != null
                && registration.downloadedAt().isAfter(now))

                || (registration.acquisitionEnd() != null
                && registration.acquisitionEnd().isAfter(now))) {

            throw new IllegalArgumentException(
                    "Dataset timestamps cannot be in the future."
            );
        }

        if (registration.downloadedAt() != null
                && registration.validatedAt().isBefore(
                registration.downloadedAt()
        )) {

            throw new IllegalArgumentException(
                    "Dataset validation cannot precede download."
            );
        }

        if (registration.datasetType() == DatasetType.NISAR) {

            requireText(
                    registration.trackId(),
                    "SAR track ID"
            );

            requireText(
                    registration.polarization(),
                    "SAR polarization"
            );

            requireText(
                    registration.productVersion(),
                    "SAR product version"
            );
        }
    }

    private static boolean requiresAcquisitionDates(
            DatasetType datasetType) {

        return datasetType == DatasetType.ERA5_LAND

                || datasetType == DatasetType.SENTINEL_1

                || datasetType == DatasetType.NISAR;
    }

    private static void requireText(
            String value,
            String fieldName) {

        if (value == null || value.isBlank()) {

            throw new IllegalArgumentException(
                    fieldName + " is required."
            );
        }
    }

    private static Timestamp toTimestamp(
            Instant instant) {

        return instant == null
                ? null
                : Timestamp.from(instant);
    }

    private static Instant toInstant(
            Timestamp timestamp) {

        return timestamp == null
                ? null
                : timestamp.toInstant();
    }

    private static final RowMapper<DatasetRecord>
            DATASET_ROW_MAPPER = (rs, rowNumber) ->

            new DatasetRecord(

                    rs.getObject(
                            "id",
                            UUID.class
                    ),

                    DatasetType.valueOf(
                            rs.getString("dataset_type")
                    ),

                    rs.getString("dataset_key"),

                    rs.getString("source"),

                    rs.getString("relative_path"),

                    rs.getString("originating_aoi_code"),

                    rs.getString("compatibility_key"),

                    rs.getString("track_id"),

                    rs.getString("polarization"),

                    rs.getString("product_version"),

                    new GeographicCoverage(

                            rs.getDouble("min_longitude"),

                            rs.getDouble("min_latitude"),

                            rs.getDouble("max_longitude"),

                            rs.getDouble("max_latitude")
                    ),

                    toInstant(
                            rs.getTimestamp("acquisition_start")
                    ),

                    toInstant(
                            rs.getTimestamp("acquisition_end")
                    ),

                    toInstant(
                            rs.getTimestamp("downloaded_at")
                    ),

                    toInstant(
                            rs.getTimestamp("validated_at")
                    ),

                    toInstant(
                            rs.getTimestamp("registered_at")
                    ),

                    toInstant(
                            rs.getTimestamp("updated_at")
                    ),

                    toInstant(
                            rs.getTimestamp("last_reused_at")
                    ),

                    rs.getLong("reuse_count"),

                    rs.getObject(
                            "size_bytes",
                            Long.class
                    ),

                    rs.getString("checksum"),

                    DatasetStatus.valueOf(
                            rs.getString("status")
                    )
            );
}
