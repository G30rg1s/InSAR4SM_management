package InSAR4SMCore.InSAR4SMWebInterface;

import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.AOIEntity;
import InSAR4SMCore.InSAR4SMDataAcquisition.SoilGrids.SoilGridsDataService;
import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressService;
import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressSnapshot;
import InSAR4SMCore.InSAR4SMStorage.InSAR4SMStorageService;

import lombok.extern.slf4j.Slf4j;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.io.IOException;

import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Service
public class DashboardStore {

    public static final String SELECTED_PROGRESS_KEY =
            "aoi-download-selected";

    public static final String ALL_PROGRESS_KEY =
            "aoi-download-all";

    private final JdbcTemplate db;
    private final Path storageRoot;
    private final Path workspace;
    private final InSAR4SMStorageService storageService;

    private final ProgressService progressService;
    private final SoilGridsDataService soilGridsDataService;

    private final AtomicBoolean running =
            new AtomicBoolean(false);

    private boolean ready;

    public enum DownloadResult {
        DOWNLOADED,
        SKIPPED
    }

    public record AcquisitionResult(
            long total,
            long processed,
            long downloaded,
            long skipped,
            long failed
    ) {}

    private static class AcquisitionCounters {

        long total;
        long processed;
        long downloaded;
        long skipped;
        long failed;

        long currentId;
    }

    public DashboardStore(
            JdbcTemplate db,
            ProgressService progressService,
            SoilGridsDataService soilGridsDataService,
            InSAR4SMStorageService storageService
    ) {

        this.db = db;
        this.progressService = progressService;
        this.soilGridsDataService = soilGridsDataService;
        this.storageService = Objects.requireNonNull(storageService);

        // Always use the selected shared storage root. This is the same
        // directory exposed to the scientific container as /data/aois.
        this.storageRoot = storageService.getStorageRoot()
                .toAbsolutePath()
                .normalize();
        this.workspace = storageRoot.resolve("aois");
    }

    private synchronized void ensureSchema() {

        if (ready) {
            return;
        }

        db.execute("""
                CREATE TABLE IF NOT EXISTS aoi_exports (
                    aoi_id BIGINT PRIMARY KEY
                        REFERENCES aois(id) ON DELETE CASCADE,
                    exported_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """);

        db.execute("""
                CREATE TABLE IF NOT EXISTS soilgrids_downloads (
                    aoi_id BIGINT PRIMARY KEY
                        REFERENCES aois(id) ON DELETE CASCADE,
                    downloaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """);

        db.execute("""
                CREATE INDEX IF NOT EXISTS idx_aois_dashboard_geom
                ON aois USING GIST (geometry)
                """);

        ready = true;
    }

    // --------------------------------------------------
    // Overview
    // --------------------------------------------------

    public Map<String, Object> overview() {

        ensureSchema();

        return db.queryForMap("""
                SELECT
                    count(*) AS total,

                    count(e.aoi_id) AS prepared,

                    count(*) - count(e.aoi_id)
                        AS unprepared,

                    count(s.aoi_id)
                        AS soilgrids_downloaded,

                    count(*) - count(s.aoi_id)
                        AS soilgrids_missing,

                    count(*) FILTER (
                        WHERE e.aoi_id IS NOT NULL
                        AND s.aoi_id IS NOT NULL
                    ) AS fully_available

                FROM aois a

                LEFT JOIN aoi_exports e
                    ON e.aoi_id = a.id

                LEFT JOIN soilgrids_downloads s
                    ON s.aoi_id = a.id
                """);
    }

    // --------------------------------------------------
    // Inventory
    // --------------------------------------------------

    public List<Map<String, Object>> inventory(
            String filter,
            String search,
            int page
    ) {

        ensureSchema();

        String normalizedFilter =
                filter == null ? "" : filter.trim().toLowerCase(Locale.ROOT);

        String normalizedSearch =
                search == null ? "" : search.trim();

        if (normalizedSearch.length() > 100) {
            throw new IllegalArgumentException("Invalid AOI search length.");
        }

        int normalizedPage =
                Math.max(0, page);

        String condition = switch (normalizedFilter) {

            case "prepared" ->
                    " AND e.aoi_id IS NOT NULL ";

            case "unprepared" ->
                    " AND e.aoi_id IS NULL ";

            case "soilgrids_downloaded" ->
                    " AND s.aoi_id IS NOT NULL ";

            case "soilgrids_missing" ->
                    " AND s.aoi_id IS NULL ";

            case "fully_available" ->
                    """
                    AND e.aoi_id IS NOT NULL
                    AND s.aoi_id IS NOT NULL
                    """;

            default -> "";
        };

        return db.queryForList("""
                SELECT
                    a.id,
                    a.code,
                    a.land_percentage,

                    ST_X(
                        ST_Transform(
                            ST_Centroid(a.geometry), 4326
                        )
                    ) AS lon,

                    ST_Y(
                        ST_Transform(
                            ST_Centroid(a.geometry), 4326
                        )
                    ) AS lat,

                    e.exported_at::text AS exported_at,

                    s.downloaded_at::text
                        AS soilgrids_downloaded_at,

                    (e.aoi_id IS NOT NULL)
                        AS prepared,

                    (s.aoi_id IS NOT NULL)
                        AS soilgrids_downloaded

                FROM aois a

                LEFT JOIN aoi_exports e
                    ON e.aoi_id = a.id

                LEFT JOIN soilgrids_downloads s
                    ON s.aoi_id = a.id

                WHERE position(
                    lower(?) in lower(a.code)
                ) > 0

                """ + condition + """

                ORDER BY a.id
                LIMIT 51 OFFSET ?

                """,
                normalizedSearch,
                (long) normalizedPage * 50
        );
    }

    // --------------------------------------------------
    // Exact AOI code search for Individual execution
    // --------------------------------------------------

    /**
     * Resolve the complete AOI code independently of the visible map,
     * inventory page or preparation status. Coordinates and bounds are
     * returned in WGS84 for direct map navigation.
     */
    public Optional<Map<String, Object>> findAoiByCode(String code) {

        if (code == null) {
            throw new IllegalArgumentException("AOI code is required.");
        }

        String normalized = code.trim().toUpperCase(Locale.ROOT);
        if (!validAoiCode(normalized)) {
            throw new IllegalArgumentException("Invalid AOI code. Example: AOI-432-1348.");
        }

        ensureSchema();

        return db.queryForList("""
                SELECT
                    a.id,
                    a.code,
                    a.land_percentage,
                    ST_X(ST_Transform(ST_Centroid(a.geometry), 4326)) AS lon,
                    ST_Y(ST_Transform(ST_Centroid(a.geometry), 4326)) AS lat,
                    ST_XMin(Box2D(g.wgs84)) AS west,
                    ST_YMin(Box2D(g.wgs84)) AS south,
                    ST_XMax(Box2D(g.wgs84)) AS east,
                    ST_YMax(Box2D(g.wgs84)) AS north,
                    ST_AsGeoJSON(g.wgs84, 9) AS geometry_geojson,
                    (e.aoi_id IS NOT NULL) AS prepared,
                    (s.aoi_id IS NOT NULL) AS soilgrids_downloaded
                FROM aois a
                CROSS JOIN LATERAL (
                    SELECT ST_Transform(a.geometry, 4326) AS wgs84
                ) g
                LEFT JOIN aoi_exports e ON e.aoi_id = a.id
                LEFT JOIN soilgrids_downloads s ON s.aoi_id = a.id
                WHERE a.code = ?
                """, normalized).stream().findFirst();
    }

    private static boolean validAoiCode(String code) {
        return code != null && code.length() <= 50
                && code.matches("AOI--?\\d+--?\\d+");
    }

    // --------------------------------------------------
    // Visible map cells
    // --------------------------------------------------

    public Map<String, Object> cells(
            double west,
            double south,
            double east,
            double north
    ) {

        ensureSchema();

        String sql = """
                WITH bounds AS (

                    SELECT ST_Transform(
                        ST_Segmentize(
                            ST_MakeEnvelope(?,?,?,?,4326),
                            0.25
                        ),
                        3035
                    ) AS g

                ), chosen AS (

                    SELECT
                        a.id,
                        a.code,
                        a.land_percentage,
                        a.geometry,

                        (e.aoi_id IS NOT NULL)
                            AS prepared,

                        (s.aoi_id IS NOT NULL)
                            AS soilgrids_downloaded

                    FROM aois a

                    CROSS JOIN bounds b

                    LEFT JOIN aoi_exports e
                        ON e.aoi_id = a.id

                    LEFT JOIN soilgrids_downloads s
                        ON s.aoi_id = a.id

                    WHERE a.geometry && b.g

                    AND ST_Intersects(
                        a.geometry,
                        b.g
                    )

                    ORDER BY a.id

                    LIMIT 6001
                )

                SELECT
                    count(*) AS n,

                    COALESCE(

                        jsonb_agg(
                            jsonb_build_object(

                                'type', 'Feature',

                                'geometry',
                                ST_AsGeoJSON(
                                    ST_Transform(
                                        geometry,4326
                                    ),
                                    7
                                )::jsonb,

                                'properties',
                                jsonb_build_object(

                                    'id', id,

                                    'code', code,

                                    'landPercentage',
                                    land_percentage,

                                    'prepared',
                                    prepared,

                                    'soilgridsDownloaded',
                                    soilgrids_downloaded
                                )
                            )
                        ),

                        '[]'::jsonb

                    )::text AS features

                FROM chosen
                """;

        return db.queryForMap(
                sql,
                west,
                south,
                east,
                north
        );
    }

    // --------------------------------------------------
    // Geographic selection
    // --------------------------------------------------

    public List<Long> idsInCountry(String wkt) {

        ensureSchema();

        return db.queryForList("""
                WITH country AS (

                    SELECT ST_Transform(
                        ST_GeomFromText(?,4326),
                        3035
                    ) AS g
                )

                SELECT a.id

                FROM aois a

                CROSS JOIN country c

                WHERE a.geometry && c.g

                AND ST_Intersects(
                    a.geometry,
                    c.g
                )

                AND NOT ST_Touches(
                    a.geometry,
                    c.g
                )

                ORDER BY a.id

                """,
                Long.class,
                wkt
        );
    }

    // --------------------------------------------------
    // Administrative boundary selection
    // --------------------------------------------------

    public List<Long> idsInAdministrativeBoundary(
            long boundaryId
    ) {

        if (boundaryId <= 0) {

            throw new IllegalArgumentException(
                    "Invalid administrative boundary ID."
            );
        }

        ensureSchema();

        Boolean exists = db.queryForObject("""
                SELECT EXISTS (
                    SELECT 1
                    FROM administrative_boundaries
                    WHERE id = ?
                )
                """,
                Boolean.class,
                boundaryId
        );

        if (!Boolean.TRUE.equals(exists)) {

            throw new IllegalArgumentException(
                    "Unknown administrative boundary: "
                            + boundaryId
            );
        }

        // Both geometries are stored in EPSG:3035.
        // Use the original stored geometry,
        // not the simplified map outline.

        return db.queryForList("""
                SELECT a.id

                FROM administrative_boundaries b

                JOIN aois a
                    ON a.geometry && b.geometry

                WHERE b.id = ?

                AND ST_Intersects(
                    a.geometry,
                    b.geometry
                )

                AND NOT ST_Touches(
                    a.geometry,
                    b.geometry
                )

                ORDER BY a.id

                """,
                Long.class,
                boundaryId
        );
    }

    // --------------------------------------------------
    // AOI pagination
    // --------------------------------------------------

    public List<Long> nextIds(long after) {

        return db.queryForList("""
                SELECT id
                FROM aois
                WHERE id > ?
                ORDER BY id
                LIMIT 250
                """,
                Long.class,
                after
        );
    }

    // --------------------------------------------------
    // Single AOI GeoJSON preparation
    // --------------------------------------------------

    public synchronized DownloadResult prepare(
            long id
    ) throws IOException {

        if (id <= 0) {
            throw new IllegalArgumentException("Invalid AOI identifier.");
        }

        ensureSchema();
        verifyStorageRoot();

        List<Map<String, Object>> rows = db.queryForList("""
                SELECT

                    code,

                    jsonb_build_object(

                        'type', 'FeatureCollection',

                        'features',

                        jsonb_build_array(
                            jsonb_build_object(

                                'type', 'Feature',

                                'properties',
                                jsonb_build_object(
                                    'id', id,
                                    'code', code
                                ),

                                'geometry',
                                ST_AsGeoJSON(
                                    ST_Transform(
                                        geometry,4326
                                    ),
                                    9
                                )::jsonb
                            )
                        )

                    )::text AS geojson

                FROM aois
                WHERE id = ?

                """,
                id
        );

        Map<String, Object> row = rows.stream().findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unknown AOI identifier."));

        String code =
                (String) row.get("code");

        String content =
                (String) row.get("geojson");

        Path directory =
                getAOIDirectory(code);

        Path file =
                directory.resolve("aoi.geojson");

        verifyNoSymbolicPath(directory);
        Files.createDirectories(directory);
        verifyNoSymbolicPath(file);
        if (!directory.toRealPath().startsWith(storageRoot.toRealPath())) {
            throw new IOException("AOI directory escapes shared storage.");
        }

        // Skip an existing correct GeoJSON.

        if (isValidAOIFile(file, content)) {

            markAOIAvailable(id);

            log.debug(
                    "AOI GeoJSON already available: {}",
                    code
            );

            return DownloadResult.SKIPPED;
        }

        // Remove outdated availability information.

        db.update("""
                DELETE FROM aoi_exports
                WHERE aoi_id = ?
                """,
                id
        );

        // The recommended free space is advisory. Only the actual bytes
        // needed for this GeoJSON write are required here.
        storageService.requireAvailableSpace(content.getBytes(StandardCharsets.UTF_8).length);

        Path temporaryFile = Files.createTempFile(
                directory,
                "aoi-",
                ".part"
        );

        try {

            Files.writeString(
                    temporaryFile,
                    content,
                    StandardCharsets.UTF_8
            );

            moveFile(
                    temporaryFile,
                    file
            );

            markAOIAvailable(id);

            log.debug(
                    "AOI GeoJSON prepared: {}",
                    code
            );

            return DownloadResult.DOWNLOADED;

        } finally {

            Files.deleteIfExists(
                    temporaryFile
            );
        }
    }

    private boolean isValidAOIFile(
            Path file,
            String expectedContent
    ) {

        try {

            return Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)
                    && Files.readString(
                    file,
                    StandardCharsets.UTF_8
            ).equals(expectedContent);

        } catch (IOException e) {

            return false;
        }
    }

    private void markAOIAvailable(long id) {

        db.update("""
                INSERT INTO aoi_exports(aoi_id)
                VALUES (?)

                ON CONFLICT(aoi_id)
                DO NOTHING
                """,
                id
        );
    }

    // --------------------------------------------------
    // Download selected AOIs
    // --------------------------------------------------

    public AcquisitionResult downloadSelected(
            Collection<Long> ids
    ) throws InterruptedException {

        if (ids == null || ids.isEmpty()) {

            throw new IllegalArgumentException(
                    "No AOIs selected."
            );
        }

        Set<Long> uniqueIds =
                new LinkedHashSet<>(ids);

        if (uniqueIds.stream().anyMatch(id -> id == null || id <= 0)) {

            throw new IllegalArgumentException(
                    "Invalid AOI identifier."
            );
        }

        String key = SELECTED_PROGRESS_KEY;

        acquireExecutionLock();

        try {

            AcquisitionCounters counters =
                    new AcquisitionCounters();

            counters.total = uniqueIds.size();

            progressService.start(
                    key,
                    "Preparing selected AOIs",
                    counters.total,
                    "aois"
            );

            for (Long id : uniqueIds) {

                checkInterrupted();

                processAOI(
                        id,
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
                    "AOI acquisition interrupted"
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
    // Download all European AOIs
    // --------------------------------------------------

    public AcquisitionResult downloadAll()
            throws InterruptedException {

        String key = ALL_PROGRESS_KEY;

        acquireExecutionLock();

        try {

            AcquisitionCounters counters =
                    new AcquisitionCounters();

            counters.total = total();

            if (counters.total <= 0) {

                throw new IllegalStateException(
                        "European AOI grid is not initialized."
                );
            }

            progressService.start(
                    key,
                    "Preparing all European AOIs",
                    counters.total,
                    "aois"
            );

            long after = 0;

            while (true) {

                checkInterrupted();

                List<Long> ids = nextIds(after);

                if (ids.isEmpty()) {
                    break;
                }

                for (Long id : ids) {

                    checkInterrupted();

                    processAOI(
                            id,
                            key,
                            counters
                    );

                    after = id;
                }
            }

            if (counters.processed
                    != counters.total) {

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
                    "European AOI acquisition interrupted"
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
    // AOI acquisition progress
    // --------------------------------------------------

    private void processAOI(
            long id,
            String key,
            AcquisitionCounters counters
    ) {

        counters.currentId = id;

        updateProgress(
                key,
                counters
        );

        try {

            DownloadResult result =
                    prepare(id);

            if (result == DownloadResult.SKIPPED) {

                counters.skipped++;

            } else {

                counters.downloaded++;
            }

        } catch (IOException | RuntimeException e) {

            counters.failed++;

            log.error(
                    "AOI preparation failed for ID {}",
                    id,
                    e
            );
        }

        counters.processed++;

        updateProgress(
                key,
                counters
        );

        if (counters.processed % 1000 == 0
                || counters.processed == counters.total) {

            log.info(
                    "AOI acquisition: {} / {}. "
                            + "Downloaded: {}. "
                            + "Skipped: {}. "
                            + "Failed: {}.",
                    counters.processed,
                    counters.total,
                    counters.downloaded,
                    counters.skipped,
                    counters.failed
            );
        }
    }

    private void updateProgress(
            String key,
            AcquisitionCounters counters
    ) {

        progressService.update(
                key,
                counters.processed,
                buildProgressMessage(counters)
        );
    }

    private String buildProgressMessage(
            AcquisitionCounters counters
    ) {

        long remaining = Math.max(
                0,
                counters.total - counters.processed
        );

        return "Current AOI ID: "
                + counters.currentId

                + " | Processed: "
                + counters.processed
                + " / "
                + counters.total

                + " | Downloaded: "
                + counters.downloaded

                + " | Skipped: "
                + counters.skipped

                + " | Failed: "
                + counters.failed

                + " | Remaining: "
                + remaining;
    }

    private AcquisitionResult finish(
            String key,
            AcquisitionCounters counters
    ) {

        String message =
                buildProgressMessage(counters);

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

            log.warn(message);

        } else {

            progressService.complete(
                    key,
                    message
            );

            log.info(message);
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
    // SoilGrids availability
    // --------------------------------------------------

    public void markSoilGridsAvailable(
            long id
    ) {

        ensureSchema();

        db.update("""
                INSERT INTO soilgrids_downloads(aoi_id)
                VALUES (?)

                ON CONFLICT(aoi_id)
                DO NOTHING
                """,
                id
        );
    }

    public void markSoilGridsUnavailable(
            long id
    ) {

        ensureSchema();

        db.update("""
                DELETE FROM soilgrids_downloads
                WHERE aoi_id = ?
                """,
                id
        );
    }

    public boolean refreshSoilGridsStatus(
            AOIEntity aoi
    ) {

        if (aoi == null || aoi.getId() == null) {

            throw new IllegalArgumentException(
                    "Invalid AOI."
            );
        }

        boolean available =
                soilGridsDataService.isAvailable(aoi);

        if (available) {

            markSoilGridsAvailable(
                    aoi.getId()
            );

        } else {

            markSoilGridsUnavailable(
                    aoi.getId()
            );
        }

        return available;
    }

    // --------------------------------------------------
    // Execution state
    // --------------------------------------------------

    private void acquireExecutionLock() {

        if (!running.compareAndSet(false, true)) {

            throw new IllegalStateException(
                    "An AOI acquisition is already running."
            );
        }
    }

    private void checkInterrupted()
            throws InterruptedException {

        if (Thread.currentThread().isInterrupted()) {

            throw new InterruptedException(
                    "AOI acquisition interrupted."
            );
        }
    }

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

    // --------------------------------------------------
    // File paths
    // --------------------------------------------------

    public Path getAOIDirectory(
            String code
    ) {

        if (!validAoiCode(code)) {

            throw new IllegalArgumentException(
                    "Invalid AOI code."
            );
        }

        Path directory =
                workspace.resolve(code).normalize();

        if (!directory.startsWith(workspace)) {

            throw new IllegalArgumentException(
                    "Unsafe AOI path."
            );
        }

        return directory;
    }

    public Path getAOIPath(
            String code
    ) {

        return getAOIDirectory(code)
                .resolve("aoi.geojson");
    }

    private void verifyStorageRoot() throws IOException {
        // Do not create a replacement storage root if the configured mount
        // is missing or inaccessible.
        storageService.getStorageSnapshot();
        if (!Files.isDirectory(storageRoot, LinkOption.NOFOLLOW_LINKS)
                || !storageRoot.toRealPath().equals(storageRoot)) {
            throw new IOException("The configured shared storage root is not a real directory.");
        }
    }

    private void verifyNoSymbolicPath(Path path) throws IOException {
        if (!path.isAbsolute() || !path.equals(path.normalize())
                || !path.startsWith(workspace)) {
            throw new IOException("Invalid AOI storage path.");
        }
        Path current = storageRoot;
        for (Path component : storageRoot.relativize(path)) {
            current = current.resolve(component);
            if (Files.isSymbolicLink(current)) {
                throw new IOException("Symbolic AOI storage paths are forbidden.");
            }
        }
    }

    private void moveFile(
            Path source,
            Path destination
    ) throws IOException {

        try {

            Files.move(
                    source,
                    destination,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING
            );

        } catch (AtomicMoveNotSupportedException e) {

            Files.move(
                    source,
                    destination,
                    StandardCopyOption.REPLACE_EXISTING
            );
        }
    }

    public long total() {

        Long count = db.queryForObject(
                "SELECT count(*) FROM aois",
                Long.class
        );

        return count == null ? 0 : count;
    }
}
