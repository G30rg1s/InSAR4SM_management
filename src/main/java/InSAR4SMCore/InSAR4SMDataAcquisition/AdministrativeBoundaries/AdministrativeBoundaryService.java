package InSAR4SMCore.InSAR4SMDataAcquisition.AdministrativeBoundaries;

import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.AOICoordinateService;
import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.AOIGeographicDataReader;
import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.EuropeBoundaryService;

import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressService;
import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressSnapshot;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.geotools.api.feature.simple.SimpleFeature;
import org.geotools.api.filter.Filter;
import org.geotools.api.referencing.operation.TransformException;

import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.prep.PreparedGeometry;
import org.locationtech.jts.geom.prep.PreparedGeometryFactory;
import org.locationtech.jts.geom.util.GeometryFixer;
import org.locationtech.jts.geom.util.PolygonExtracter;
import org.locationtech.jts.io.WKBWriter;
import org.locationtech.jts.operation.overlayng.OverlayNG;
import org.locationtech.jts.operation.overlayng.OverlayNGRobust;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Service
@RequiredArgsConstructor
public class AdministrativeBoundaryService {

    public static final String PROGRESS_KEY =
            "administrative-boundaries-initialization";

    public static final String NUTS_PROGRESS_KEY =
            "administrative-nuts-import";

    public static final String LAU_PROGRESS_KEY =
            "administrative-lau-import";

    public static final String HIERARCHY_PROGRESS_KEY =
            "administrative-hierarchy";

    private static final String NUTS_SOURCE =
            "GISCO_NUTS_2024";

    private static final String LAU_SOURCE =
            "GISCO_LAU_2024";

    // Revision of the GISCO import, not a certificate of European coverage.
    private static final String IMPORT_KEY = "GISCO_2024";
    private static final int IMPORT_REVISION = 8;
    private static final String ELSTAT_SOURCE = "ELSTAT_REGIONAL_UNITS_2021";
    private static final String ELSTAT_IMPORT_KEY = "administrative-elstat-import";

    // Mapping specific to the verified ELSTAT RegionalUnits2021 CODE field.
    private static String greekParent(String code) {
        if ("99".equals(code)) return null; // Mount Athos is autonomous.
        if (!code.matches("[0-9]{2}")) throw new IllegalArgumentException("Invalid ELSTAT code: " + code);
        int n = Integer.parseInt(code);
        if (n >= 1 && n <= 6) return "EL51";
        if (n >= 7 && n <= 13) return "EL52";
        if (n >= 14 && n <= 17) return "EL53";
        if (n >= 18 && n <= 21) return "EL54";
        if (n >= 22 && n <= 26) return "EL61";
        if (n >= 27 && n <= 31) return "EL64";
        if (n >= 32 && n <= 36) return "EL62";
        if (n >= 37 && n <= 39) return "EL63";
        if (n >= 40 && n <= 44) return "EL65";
        if (n >= 45 && n <= 52) return "EL30";
        if (n >= 53 && n <= 57) return "EL41";
        if (n >= 58 && n <= 70) return "EL42";
        if (n >= 71 && n <= 74) return "EL43";
        throw new IllegalArgumentException("Unknown ELSTAT code: " + code);
    }
    // Regional selection uses NUTS 2024; statistical units are not
    // automatically legal administrative divisions.
    private static final String HIDDEN_LEVEL = "Excluded regional level";

    /** Selection levels for the existing regional datasets only.
     * NUTS labels describe statistical geography, not a guarantee of legal equivalence.
     * Unlisted countries retain the available NUTS levels without invented local types.
     */
    private static String regionalType(String country, int level) {
        return switch (country) {
            case "EL" -> level == 2 ? "Region (NUTS 2)" : null;
            case "DE" -> switch (level) {
                case 1 -> "Federal state (NUTS 1)";
                case 3 -> "District / independent city (NUTS 3)";
                default -> null;
            };
            // French NUTS 1/2 must not be presented as the current legal regions.
            case "FR" -> switch (level) {
                case 2 -> "Statistical region (NUTS 2)";
                case 3 -> "Statistical subdivision (NUTS 3)";
                default -> null;
            };
            case "ES" -> switch (level) {
                case 2 -> "Autonomous community / city (NUTS 2)";
                case 3 -> "Province / island unit (NUTS 3)";
                default -> null;
            };
            case "IT" -> switch (level) {
                case 2 -> "Region (NUTS 2)";
                case 3 -> "Statistical subdivision (NUTS 3)";
                default -> null;
            };
            case "BE" -> switch (level) {
                case 1 -> "Region (NUTS 1)";
                case 2 -> "Regional subdivision (NUTS 2)";
                default -> null;
            };
            case "AT" -> level == 2 ? "Federal state (NUTS 2)" : null;
            case "NL" -> level == 2 ? "Province (NUTS 2)" : null;
            case "DK" -> level == 2 ? "Region (NUTS 2)" : null;
            case "PL" -> level == 2 ? "Statistical region (NUTS 2)" : null;
            case "CZ", "SK", "RO", "BG", "HR", "HU", "SE", "FI",
                 "CH", "NO", "AL", "RS" ->
                    level == 3 ? "Statistical region (NUTS 3)" : null;
            default -> "Statistical region (NUTS " + level + ")";
        };
    }

    private static final String UK_SOURCE = UKAdministrativeBoundaryService.SOURCE;
    private static final String UK_STORE_KEY = "administrative-uk-storage";

    private final AdministrativeBoundaryConfiguration configuration;

    private final AdministrativeBoundaryDataService dataService;
    private final UKAdministrativeBoundaryDataService ukDataService;
    private final UKAdministrativeBoundaryService ukService;

    private final AdministrativeBoundaryRepository repository;

    private final AOIGeographicDataReader geographicDataReader;

    private final AOICoordinateService coordinateService;

    private final EuropeBoundaryService europeBoundaryService;

    private final ProgressService progressService;

    private final TransactionTemplate transactionTemplate;

    private final JdbcTemplate db;

    private final AtomicBoolean running =
            new AtomicBoolean(false);

    // --------------------------------------------------
    // Result records
    // --------------------------------------------------

    public record ImportResult(
            long nutsProcessed,
            long lauProcessed,
            long totalBoundaries,
            long unresolvedLauParents
    ) {}

    public record BoundaryOption(
            Long id,
            String name,
            String nameEnglish,
            String countryCode,
            Integer adminLevel,
            String administrativeType,
            Long parentId,
            boolean municipality
    ) {}

    public record CountryCoverage(
            String countryCode,
            long boundaries,
            long municipalities
    ) {}

    // --------------------------------------------------
    // Database upsert
    // --------------------------------------------------

    private static final String UPSERT_SQL = """
            INSERT INTO administrative_boundaries (
                source_id,
                source,
                country_code,
                name,
                admin_level,
                administrative_type,
                parent_id,
                municipality,
                geometry
            )
            VALUES (
                ?, ?, ?, ?, ?, ?, NULL, ?,
                ST_GeomFromWKB(?, 3035)
            )
            ON CONFLICT (
                source,
                source_id,
                country_code
            )
            DO UPDATE SET
                name = EXCLUDED.name,
                admin_level = EXCLUDED.admin_level,
                administrative_type =
                    EXCLUDED.administrative_type,
                municipality = EXCLUDED.municipality,
                geometry = EXCLUDED.geometry
            """;

    // --------------------------------------------------
    // Initialization
    // --------------------------------------------------

    public ImportResult initializeBoundaries()
            throws IOException, InterruptedException {

        if (!running.compareAndSet(false, true)) {

            throw new IllegalStateException(
                    "Administrative boundary initialization "
                            + "is already running."
            );
        }

        try {

            progressService.clear(NUTS_PROGRESS_KEY);
            progressService.clear(LAU_PROGRESS_KEY);
            progressService.clear(HIERARCHY_PROGRESS_KEY);
            progressService.clear(UK_STORE_KEY);
            progressService.clear(ELSTAT_IMPORT_KEY);

            progressService.start(
                    PROGRESS_KEY,
                    "Preparing administrative boundaries",
                    -1,
                    "boundaries"
            );

            validateConfiguration();

            checkInterrupted();

            Geometry studyArea =
                    europeBoundaryService.loadBoundary();

            PreparedGeometry preparedStudyArea =
                    PreparedGeometryFactory.prepare(
                            studyArea
                    );

            progressService.update(
                    PROGRESS_KEY,
                    0,
                    "Acquiring administrative datasets"
            );

            // Acquire NUTS and ELSTAT regional units.
            dataService.acquireData();
            checkInterrupted();
            ukDataService.acquireData();
            checkInterrupted();
            var ukRows = ukService.prepareBoundaries(studyArea);
            checkInterrupted();


            checkInterrupted();

            ensureSpatialIndexes();

            progressService.update(
                    PROGRESS_KEY,
                    0,
                    "Importing administrative boundaries"
            );

            ImportResult result =
                    transactionTemplate.execute(status -> {

                        try {

                            // Preserve legacy rows and IDs, but hide old regional levels
                            // until they are explicitly included by this revision.
                            db.update("""
                                    UPDATE administrative_boundaries
                                    SET administrative_type = ?, parent_id = NULL, municipality = false
                                    WHERE source = ?
                                    """, HIDDEN_LEVEL, NUTS_SOURCE);
                            long nutsCount = importDataset(
                                    AdministrativeBoundaryDataService.Dataset.NUTS,
                                    studyArea,
                                    preparedStudyArea
                            );
                            // Legacy result fields retained for DashboardJobs compatibility.
                            long lauCount = 0;

                            if (nutsCount == 0) {

                                throw new IllegalStateException(
                                        "Administrative datasets "
                                                + "contain no usable features."
                                );
                            }

                            checkImportInterrupted();

                            progressService.update(
                                    PROGRESS_KEY,
                                    nutsCount + lauCount,
                                    "Building administrative hierarchy"
                            );

                            long unresolvedParents = buildHierarchy();
                            long elstatCount = importGreekRegionalUnits(studyArea);

                            checkImportInterrupted();

                            progressService.start(UK_STORE_KEY,
                                    "UK hierarchy - PostGIS storage", ukRows.size(), "boundaries");
                            long ukCount = ukService.storePrepared(ukRows);
                            progressService.update(UK_STORE_KEY, ukCount,
                                    "ONS rows stored; awaiting transaction commit");
                            checkImportInterrupted();
                            long total = getTotalBoundaries();

                            recordCompletedImport();

                            progressService.update(
                                    PROGRESS_KEY,
                                    nutsCount + lauCount + ukCount + elstatCount,
                                    "Waiting for database commit"
                            );

                            return new ImportResult(
                                    nutsCount,
                                    lauCount,
                                    total,
                                    unresolvedParents
                            );

                        } catch (IOException e) {

                            throw new UncheckedIOException(e);
                        }
                    });

            if (result == null) {

                throw new IllegalStateException(
                        "Administrative import returned no result."
                );
            }

            progressService.complete(
                    HIERARCHY_PROGRESS_KEY,
                    "Regional hierarchy stored."
            );

            progressService.complete(UK_STORE_KEY, "ONS hierarchy committed.");
            progressService.complete(ELSTAT_IMPORT_KEY, "ELSTAT regional units committed.");
            progressService.complete(
                    PROGRESS_KEY,
                    "GISCO, ELSTAT and ONS administrative import committed. "
                            + "Available regional coverage only; statistical regions may differ from legal divisions."
            );

            log.info(
                    "Administrative boundary import completed: {}",
                    result
            );

            return result;

        } catch (UncheckedIOException e) {

            failProgress(e.getMessage());

            throw e.getCause();

        } catch (InterruptedException e) {

            Thread.currentThread().interrupt();

            failProgress(
                    "Administrative initialization interrupted."
            );

            throw e;

        } catch (IOException | RuntimeException e) {

            failProgress(e.getMessage());

            log.error(
                    "Administrative boundary initialization failed.",
                    e
            );

            throw e;

        } finally {

            running.set(false);
        }
    }

    // --------------------------------------------------
    // Spatial indexes
    // --------------------------------------------------

    private void ensureSpatialIndexes() {

        db.execute("""
                CREATE INDEX IF NOT EXISTS
                    idx_administrative_boundaries_geom
                ON administrative_boundaries
                USING GIST (geometry)
                """);

        db.execute("""
                CREATE INDEX IF NOT EXISTS
                    idx_administrative_country_parent
                ON administrative_boundaries (
                    country_code,
                    parent_id
                )
                """);
    }

    // --------------------------------------------------
    // Dataset import
    // --------------------------------------------------

    private long importDataset(
            AdministrativeBoundaryDataService.Dataset dataset,
            Geometry studyArea,
            PreparedGeometry preparedStudyArea
    ) throws IOException {

        String progressKey = NUTS_PROGRESS_KEY;

        List<Object[]> batch =
                new ArrayList<>(
                        configuration.getBatchSize()
                );

        long[] imported = {0};

        WKBWriter writer =
                new WKBWriter(2);

        dataService.getShapefile(dataset);

        geographicDataReader.readFeatures(
                dataService.getDatasetDirectory(dataset),
                Filter.INCLUDE,
                feature -> {

                    checkImportInterrupted();

                    String countryCode = normalizeCountryCode(
                            requiredAttribute(
                                    feature,
                                    "CNTR_CODE"
                            )
                    );

                    if (!configuration.isSupportedCountry(
                            countryCode
                    )) {

                        return;
                    }

                    String sourceId;
                    String source;
                    String name;
                    int level;
                    String administrativeType;

                    if ("UK".equals(countryCode)) return;
                    source = NUTS_SOURCE;
                    sourceId = requiredAttribute(feature, "NUTS_ID");
                    level = Integer.parseInt(requiredAttribute(feature, "LEVL_CODE"));
                    if (level < 1 || level > 3) return;
                    if (sourceId.length() > 2 && sourceId.substring(2).matches("Z+")) return;
                    administrativeType = regionalType(countryCode, level);
                    if (administrativeType == null) return;
                    name = requiredAttribute(feature, "NUTS_NAME");
                    validateDecodedName(name, feature);
                    boolean municipality = false;

                    MultiPolygon geometry =
                            prepareGeometry(
                                    feature,
                                    studyArea,
                                    preparedStudyArea
                            );

                    if (geometry == null) {

                        return;
                    }

                    batch.add(new Object[]{
                            sourceId,
                            source,
                            countryCode,
                            name,
                            level,
                            administrativeType,
                            municipality,
                            writer.write(geometry)
                    });

                    if (batch.size()
                            >= configuration.getBatchSize()) {

                        imported[0] += saveBatch(batch);
                    }

                },
                progressKey,
                StandardCharsets.UTF_8
        );

        imported[0] += saveBatch(batch);

        log.info(
                "Imported dataset {}: {} boundaries",
                dataset.name(),
                imported[0]
        );

        return imported[0];
    }

    /** ELSTAT 2021: geometry is EPSG:2100, unlike GISCO EPSG:4326. */
    private long importGreekRegionalUnits(Geometry studyArea) throws IOException {
        var dataset = AdministrativeBoundaryDataService.Dataset.ELSTAT_REGIONAL_UNITS;
        dataService.getShapefile(dataset);
        // Verify the exact set of codes before marking the revision complete.
        var seen = new java.util.HashSet<String>();
        WKBWriter writer = new WKBWriter(2);
        byte[] studyWkb = writer.write(studyArea);
        geographicDataReader.readFeatures(dataService.getDatasetDirectory(dataset), Filter.INCLUDE,
                feature -> {
                    checkImportInterrupted();
                    String code = requiredAttribute(feature, "CODE");
                    if (!seen.add(code)) throw new IllegalArgumentException("Duplicate ELSTAT code: " + code);
                    String parentCode = greekParent(code);
                    String name = requiredAttribute(feature, "NAME_GR");
                    String nameEnglish = requiredAttribute(feature, "NAME_ENG");
                    validateDecodedName(name, feature);
                    validateDecodedName(nameEnglish, feature);
                    if (!(feature.getDefaultGeometry() instanceof Geometry raw) || raw.isEmpty()) {
                        throw new IllegalArgumentException("Missing ELSTAT geometry: " + code);
                    }
                    Long parentId = parentCode == null ? null : db.queryForObject("""
                            SELECT id FROM administrative_boundaries
                            WHERE source = ? AND country_code = 'EL' AND source_id = ?
                            AND admin_level = 2 AND administrative_type <> ?
                            """, Long.class, NUTS_SOURCE, parentCode, HIDDEN_LEVEL);
                    if (parentCode != null && parentId == null) {
                        throw new IllegalStateException("Missing Greek parent: " + parentCode);
                    }
                    // Transform using the actual source CRS, then clip to the existing study area.
                    int count = db.update("""
                            WITH projected AS (
                                SELECT ST_CollectionExtract(ST_MakeValid(ST_Intersection(
                                    ST_Transform(ST_MakeValid(ST_GeomFromWKB(?, 2100)), 3035),
                                    ST_Transform(ST_GeomFromWKB(?, 4326), 3035))), 3) AS geom
                            )
                            INSERT INTO administrative_boundaries
                                (source_id, source, country_code, name, name_en, admin_level,
                                 administrative_type, parent_id, municipality, geometry)
                            SELECT ?, ?, 'EL', ?, ?, ?, ?, ?, false, ST_Multi(geom)
                            FROM projected WHERE NOT ST_IsEmpty(geom) AND ST_IsValid(geom)
                                AND ST_Area(geom) > 0
                            ON CONFLICT (source, source_id, country_code) DO UPDATE SET
                                name = EXCLUDED.name, name_en = EXCLUDED.name_en,
                                admin_level = EXCLUDED.admin_level,
                                administrative_type = EXCLUDED.administrative_type,
                                parent_id = EXCLUDED.parent_id, municipality = false,
                                geometry = EXCLUDED.geometry
                            """, writer.write(raw), studyWkb, code, ELSTAT_SOURCE, name, nameEnglish,
                            parentCode == null ? 2 : 3,
                            parentCode == null ? "Autonomous territory" : "Regional Unit",
                            parentId);
                    if (count != 1) throw new IllegalStateException("ELSTAT geometry not stored: " + code);
                }, ELSTAT_IMPORT_KEY, StandardCharsets.UTF_8);
        if (seen.size() != 75 || !seen.contains("99")) {
            throw new IOException("Expected 74 Greek regional units and Mount Athos; found " + seen.size());
        }
        return seen.size();
    }

    // --------------------------------------------------
    // Geometry preparation
    // --------------------------------------------------

    private MultiPolygon prepareGeometry(
            SimpleFeature feature,
            Geometry studyArea,
            PreparedGeometry preparedStudyArea
    ) {

        if (!(feature.getDefaultGeometry()
                instanceof Geometry original)) {

            throw new IllegalArgumentException(
                    "Missing geometry: " + feature.getID()
            );
        }

        if (original.isEmpty()) {

            return null;
        }

        Geometry geometry =
                GeometryFixer.fix(original);

        geometry.setSRID(
                configuration.getSourceSrid()
        );

        if (geometry.isEmpty()
                || geometry.getArea() <= 0) {

            return null;
        }

        if (!preparedStudyArea.intersects(geometry)) {

            return null;
        }

        // Clip only when required.
        if (!preparedStudyArea.covers(geometry)) {

            geometry = OverlayNGRobust.overlay(
                    geometry,
                    studyArea,
                    OverlayNG.INTERSECTION
            );
        }

        if (geometry.isEmpty()
                || geometry.getArea() <= 0) {

            return null;
        }

        geometry.setSRID(
                configuration.getSourceSrid()
        );

        try {

            Geometry projected =
                    GeometryFixer.fix(
                            coordinateService.toEuropeanCRS(
                                    geometry
                            )
                    );

            projected.setSRID(
                    configuration.getStorageSrid()
            );

            List<Polygon> polygons =
                    new ArrayList<>();

            for (Object part :
                    PolygonExtracter.getPolygons(projected)) {

                polygons.add((Polygon) part);
            }

            if (polygons.isEmpty()) {

                return null;
            }

            MultiPolygon result =
                    projected.getFactory()
                            .createMultiPolygon(
                                    polygons.toArray(
                                            Polygon[]::new
                                    )
                            );

            result.setSRID(
                    configuration.getStorageSrid()
            );

            if (!result.isValid()
                    || result.isEmpty()
                    || result.getArea() <= 0) {

                throw new IllegalStateException(
                        "Invalid administrative geometry: "
                                + feature.getID()
                );
            }

            return result;

        } catch (TransformException e) {

            throw new IllegalStateException(
                    "Administrative geometry transformation failed: "
                            + feature.getID(),
                    e
            );
        }
    }

    // --------------------------------------------------
    // Batch storage
    // --------------------------------------------------

    private long saveBatch(List<Object[]> batch) {

        if (batch.isEmpty()) {

            return 0;
        }

        checkImportInterrupted();

        int size = batch.size();

        db.batchUpdate(
                UPSERT_SQL,
                batch
        );

        batch.clear();

        return size;
    }

    // --------------------------------------------------
    // Administrative hierarchy
    // --------------------------------------------------

    private long buildHierarchy() {
        Long total = db.queryForObject("""
                SELECT count(*) FROM administrative_boundaries
                WHERE source = ? AND administrative_type <> ?
                """, Long.class, NUTS_SOURCE, HIDDEN_LEVEL);
        progressService.start(HIERARCHY_PROGRESS_KEY,
                "Building regional NUTS hierarchy", total == null ? 0 : total, "boundaries");
        int examined = db.update("""
                UPDATE administrative_boundaries child
                SET parent_id = (
                    SELECT parent.id FROM administrative_boundaries parent
                    WHERE parent.source = ?
                    AND parent.country_code = child.country_code
                    AND parent.administrative_type <> ?
                    AND parent.admin_level < child.admin_level
                    AND left(child.source_id, length(parent.source_id)) = parent.source_id
                    ORDER BY parent.admin_level DESC, parent.id LIMIT 1
                )
                WHERE child.source = ? AND child.administrative_type <> ?
                """, NUTS_SOURCE, HIDDEN_LEVEL, NUTS_SOURCE, HIDDEN_LEVEL);
        progressService.update(HIERARCHY_PROGRESS_KEY, examined, "Regional hierarchy evaluated");
        return 0; // Legacy unresolved LAU counter; LAU is no longer imported.
    }

    // --------------------------------------------------
    // Dynamic dropdown options
    // --------------------------------------------------

    public List<BoundaryOption> getChildren(
            String countryCode,
            Long parentId
    ) {

        String code =
                requireSupportedCountry(countryCode);

        if (parentId != null) {

            AdministrativeBoundaryEntity parent =
                    getBoundary(parentId);

            if (!code.equals(parent.getCountryCode())) {

                throw new IllegalArgumentException(
                        "Parent belongs to another country."
                );
            }

            if (parent.isMunicipality()) {

                return List.of();
            }
        }

        // Load only metadata, not complete geometries.

        return db.query("""
                SELECT
                    id,
                    name,
                    name_en,
                    country_code,
                    admin_level,
                    administrative_type,
                    parent_id,
                    municipality

                FROM administrative_boundaries

                WHERE country_code = ?

                AND ((country_code = 'UK' AND source = ? AND municipality = false)
                    OR (country_code <> 'UK' AND source = ? AND administrative_type <> ?)
                    OR (country_code = 'EL' AND source = 'ELSTAT_REGIONAL_UNITS_2021'))
                AND parent_id IS NOT DISTINCT FROM CAST(? AS bigint)

                ORDER BY
                    admin_level,
                    name,
                    id
                """,

                (rs, rowNum) -> new BoundaryOption(
                        rs.getLong("id"),
                        rs.getString("name"),
                        rs.getString("name_en"),
                        rs.getString("country_code"),
                        rs.getInt("admin_level"),
                        rs.getString("administrative_type"),
                        rs.getObject("parent_id", Long.class),
                        rs.getBoolean("municipality")
                ),

                code,
                UK_SOURCE,
                NUTS_SOURCE,
                HIDDEN_LEVEL,
                parentId
        );
    }

    // --------------------------------------------------
    // Boundary retrieval
    // --------------------------------------------------

    public AdministrativeBoundaryEntity getBoundary(
            Long id
    ) {

        if (id == null || id <= 0) {

            throw new IllegalArgumentException(
                    "Invalid administrative boundary ID."
            );
        }

        return repository.findById(id)
                .orElseThrow(() ->
                        new IllegalArgumentException(
                                "Unknown administrative boundary: "
                                        + id
                        )
                );
    }

    // --------------------------------------------------
    // GeoJSON for map rendering
    // --------------------------------------------------

    public String getBoundaryGeoJson(Long id) {

        getBoundary(id);

        return db.queryForObject("""
                SELECT jsonb_build_object(

                    'type', 'Feature',

                    'geometry',
                    ST_AsGeoJSON(
                        ST_Transform(
                            ST_SimplifyPreserveTopology(
                                geometry,
                                ?
                            ),
                            4326
                        ),
                        6
                    )::jsonb,

                    'properties',
                    jsonb_build_object(
                        'id', id,
                        'name', name,
                        'countryCode', country_code,
                        'adminLevel', admin_level,
                        'administrativeType',
                            administrative_type,
                        'municipality', municipality
                    )

                )::text

                FROM administrative_boundaries

                WHERE id = ?
                """,
                String.class,
                configuration.getSimplificationTolerance(),
                id
        );
    }

    // --------------------------------------------------
    // Availability and coverage
    // --------------------------------------------------

    public boolean hasImportedData() {

        return repository.count() > 0;
    }

    /**
     * True only after a successful import of the current GISCO revision.
     * Existing legacy rows alone do not satisfy this check.
     * Use this for the initialization permission in DashboardJobs.
     */
    public boolean hasCurrentImport() {

        Boolean tableExists = db.queryForObject("""
                SELECT to_regclass('administrative_import_state') IS NOT NULL
                """, Boolean.class);

        if (!Boolean.TRUE.equals(tableExists)) {
            return false;
        }

        Boolean completed = db.queryForObject("""
                SELECT EXISTS (
                    SELECT 1
                    FROM administrative_import_state
                    WHERE import_key = ?
                    AND revision = ?
                )
                AND EXISTS (
                    SELECT 1 FROM administrative_boundaries
                    WHERE source = ? AND administrative_type <> ?
                )
                AND EXISTS (
                    SELECT 1 FROM administrative_boundaries
                    WHERE source = ? AND country_code = 'UK' AND municipality = false
                )
                AND (SELECT count(*) FROM administrative_boundaries
                     WHERE country_code = 'EL' AND source = ?
                     AND ((source_id = '99' AND parent_id IS NULL)
                          OR (source_id <> '99' AND parent_id IS NOT NULL))) = 75
                """, Boolean.class, IMPORT_KEY, IMPORT_REVISION,
                NUTS_SOURCE, HIDDEN_LEVEL, UK_SOURCE, ELSTAT_SOURCE);

        return Boolean.TRUE.equals(completed);
    }

    // Called only inside the same transaction as the boundary upserts.
    private void recordCompletedImport() {

        db.execute("""
                CREATE TABLE IF NOT EXISTS administrative_import_state (
                    import_key text PRIMARY KEY,
                    revision integer NOT NULL,
                    completed_at timestamptz NOT NULL
                )
                """);

        db.update("""
                INSERT INTO administrative_import_state (
                    import_key, revision, completed_at
                )
                VALUES (?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT (import_key) DO UPDATE SET
                    revision = EXCLUDED.revision,
                    completed_at = EXCLUDED.completed_at
                """, IMPORT_KEY, IMPORT_REVISION);
    }

    public long getTotalBoundaries() {

        Long count = db.queryForObject("""
                SELECT count(*) FROM administrative_boundaries
                WHERE (country_code = 'UK' AND source = ? AND municipality = false)
                   OR (country_code <> 'UK' AND source = ? AND administrative_type <> ?)
                    OR (country_code = 'EL' AND source = 'ELSTAT_REGIONAL_UNITS_2021')
                """, Long.class, UK_SOURCE, NUTS_SOURCE, HIDDEN_LEVEL);
        return count == null ? 0 : count;
    }

    public CountryCoverage getCountryCoverage(String countryCode) {
        String code = requireSupportedCountry(countryCode);
        return db.queryForObject("""
                SELECT count(*) AS boundaries FROM administrative_boundaries
                WHERE country_code = ? AND (
                    (country_code = 'UK' AND source = ? AND municipality = false)
                    OR (country_code <> 'UK' AND source = ? AND administrative_type <> ?)
                    OR (country_code = 'EL' AND source = 'ELSTAT_REGIONAL_UNITS_2021')
                )
                """, (rs, rowNum) -> new CountryCoverage(code, rs.getLong("boundaries"), 0),
                code, UK_SOURCE, NUTS_SOURCE, HIDDEN_LEVEL);
    }

    public boolean isRunning() {

        return running.get();
    }

    // --------------------------------------------------
    // Progress
    // --------------------------------------------------

    public ProgressSnapshot getProgress() {

        return progressService.get(PROGRESS_KEY);
    }

    public Map<String, Object> getDetailedProgress() {

        Map<String, Object> result =
                new LinkedHashMap<>(
                        dataService.getDetailedProgress()
                );

        result.putAll(ukDataService.getDetailedProgress());
        result.putAll(ukService.getDetailedProgress());
        result.put("ukAdministrativeStorage", progressService.get(UK_STORE_KEY));
        result.put("elstatImport", progressService.get(ELSTAT_IMPORT_KEY));

        result.put(
                "administrativeInitialization",
                getProgress()
        );

        result.put(
                "nutsImport",
                progressService.get(NUTS_PROGRESS_KEY)
        );

        result.put(
                "lauImport",
                progressService.get(LAU_PROGRESS_KEY)
        );

        result.put(
                "administrativeHierarchy",
                progressService.get(HIERARCHY_PROGRESS_KEY)
        );

        return result;
    }

    private void failProgress(String message) {

        String failure = message == null
                ? "Administrative initialization failed."
                : message;

        progressService.fail(
                PROGRESS_KEY,
                failure
        );

        for (String key : List.of(
                NUTS_PROGRESS_KEY,
                LAU_PROGRESS_KEY,
                HIERARCHY_PROGRESS_KEY, UK_STORE_KEY, ELSTAT_IMPORT_KEY
        )) {

            ProgressSnapshot snapshot =
                    progressService.get(key);

            if (snapshot != null
                    && "RUNNING".equals(snapshot.status())) {

                progressService.fail(key, failure);
            }
        }
    }

    // --------------------------------------------------
    // Country code normalization
    // --------------------------------------------------

    private String normalizeCountryCode(String code) {

        if (code == null || code.isBlank()) {

            throw new IllegalArgumentException(
                    "Invalid country code."
            );
        }

        String normalized =
                code.trim().toUpperCase(Locale.ROOT);

        return switch (normalized) {

            case "GR" -> "EL";

            case "GB" -> "UK";

            default -> normalized;
        };
    }

    private String requireSupportedCountry(String code) {

        String normalized =
                normalizeCountryCode(code);

        if (!configuration.isSupportedCountry(normalized)) {

            throw new IllegalArgumentException(
                    "Unsupported country: " + normalized
            );
        }

        return normalized;
    }

    // --------------------------------------------------
    // Feature attributes
    // --------------------------------------------------

    private void validateDecodedName(String name, SimpleFeature feature) {

        // A replacement character or C1 control in a geographic name is
        // suspicious; fail the transaction instead of storing damaged text.
        if (name.codePoints().anyMatch(cp -> cp == 0xFFFD
                || (cp >= 0x80 && cp <= 0x9F))) {
            throw new IllegalArgumentException(
                    "Invalid decoded name in feature " + feature.getID()
            );
        }
    }

    private String requiredAttribute(
            SimpleFeature feature,
            String attribute
    ) {

        Object value =
                feature.getAttribute(attribute);

        if (value == null
                || value.toString().isBlank()) {

            throw new IllegalArgumentException(
                    "Missing attribute " + attribute
                            + " in feature "
                            + feature.getID()
            );
        }

        return value.toString().trim();
    }

    // --------------------------------------------------
    // Configuration validation
    // --------------------------------------------------

    private void validateConfiguration() {

        if (configuration.getBatchSize() < 1

                || !Double.isFinite(
                configuration.getSimplificationTolerance()
        )

                || configuration.getSimplificationTolerance() < 0

                || configuration.getSourceSrid() != 4326

                || configuration.getStorageSrid() != 3035

                || configuration.getMapSrid() != 4326) {

            throw new IllegalStateException(
                    "Invalid administrative boundary configuration."
            );
        }
    }

    // --------------------------------------------------
    // Interruption
    // --------------------------------------------------

    private void checkInterrupted()
            throws InterruptedException {

        if (Thread.currentThread().isInterrupted()) {

            throw new InterruptedException(
                    "Administrative initialization interrupted."
            );
        }
    }

    private void checkImportInterrupted() {

        if (Thread.currentThread().isInterrupted()) {

            throw new IllegalStateException(
                    "Administrative import interrupted."
            );
        }
    }
}
