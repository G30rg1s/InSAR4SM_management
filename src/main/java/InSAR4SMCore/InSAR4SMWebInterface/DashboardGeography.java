package InSAR4SMCore.InSAR4SMWebInterface;

import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.GISCODataService;
import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.EuropeBoundaryService;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import org.geotools.data.shapefile.ShapefileDataStore;

import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.util.GeometryFixer;
import org.locationtech.jts.operation.overlayng.OverlayNG;
import org.locationtech.jts.operation.overlayng.OverlayNGRobust;
import org.locationtech.jts.io.WKTWriter;
import org.locationtech.jts.simplify.TopologyPreservingSimplifier;

import java.nio.file.*;
import java.util.*;
import java.io.IOException;

@Slf4j
@Service
@RequiredArgsConstructor
public class DashboardGeography {

    private static final Set<String> CODES =
            EuropeBoundaryService.EUROPE_COUNTRY_CODES;

    private static final double SIMPLIFICATION_TOLERANCE =
            0.012;

    private record Country(
            String code,
            String name,
            Geometry geometry
    ) {}

    private final GISCODataService gisco;
    private final EuropeBoundaryService boundary;
    private final JdbcTemplate db;
    private final DashboardStore store;
    private final ObjectMapper objectMapper;

    private Map<String, Country> cache;

    private String outlineJson;

    // --------------------------------------------------
    // GISCO acquisition
    // --------------------------------------------------

    public synchronized void acquire()
            throws Exception {

        log.info(
                "Preparing geographic country boundaries."
        );

        gisco.acquireData();

        boundary.invalidateCache();

        invalidateCache();

        load();

        log.info(
                "Geographic country boundaries available."
        );
    }

    // --------------------------------------------------
    // Cache management
    // --------------------------------------------------

    public synchronized void invalidateCache() {

        cache = null;

        outlineJson = null;
    }

    public synchronized boolean isLoaded() {

        return cache != null
                && outlineJson != null;
    }

    // --------------------------------------------------
    // Load geographic boundaries
    // --------------------------------------------------

    private synchronized void load()
            throws Exception {

        if (!gisco.isAvailable()) {

            invalidateCache();

            throw new IllegalStateException(
                    "GISCO country boundaries are not available. "
                            + "Download GISCO first."
            );
        }

        if (isLoaded()) {

            return;
        }

        Path extracted =
                gisco.getExtractedDirectory();

        Path shapefile =
                findShapefile(extracted);

        log.info(
                "Preparing European country map from: {}",
                shapefile
        );

        Geometry europe =
                boundary.loadBoundary();

        Map<String, Country> countries =
                new TreeMap<>();

        ShapefileDataStore dataStore =
                new ShapefileDataStore(
                        shapefile.toUri().toURL()
                );

        try (var features = dataStore
                .getFeatureSource()
                .getFeatures()
                .features()) {

            while (features.hasNext()) {

                if (Thread.currentThread()
                        .isInterrupted()) {

                    throw new InterruptedException(
                            "Country geometry processing interrupted."
                    );
                }

                var feature =
                        features.next();

                String code =
                        Objects.toString(
                                feature.getAttribute("CNTR_ID"),
                                ""
                        );

                if (!CODES.contains(code)) {

                    continue;
                }

                if (!(feature.getDefaultGeometry()
                        instanceof Geometry original)) {

                    continue;
                }

                Geometry geometry =
                        GeometryFixer.fix(original);

                if (geometry.isEmpty()
                        || geometry.getArea() <= 0) {

                    continue;
                }

                if (!geometry.getEnvelopeInternal()
                        .intersects(
                                europe.getEnvelopeInternal()
                        )) {

                    continue;
                }

                geometry = OverlayNGRobust.overlay(
                        geometry,
                        europe,
                        OverlayNG.INTERSECTION
                );

                if (geometry.isEmpty()
                        || geometry.getArea() <= 0) {

                    continue;
                }

                geometry.setSRID(4326);

                String name =
                        Objects.toString(
                                feature.getAttribute(
                                        "NAME_ENGL"
                                ),
                                code
                        );

                Country previous =
                        countries.get(code);

                if (previous != null) {

                    geometry =
                            OverlayNGRobust.overlay(
                                    previous.geometry(),
                                    geometry,
                                    OverlayNG.UNION
                            );

                    geometry.setSRID(4326);
                }

                countries.put(
                        code,
                        new Country(
                                code,
                                name,
                                geometry
                        )
                );
            }

        } finally {

            dataStore.dispose();
        }

        if (countries.isEmpty()) {

            throw new IOException(
                    "No European country geometries found."
            );
        }

        String generatedOutline =
                buildOutlineJson(countries.values());

        outlineJson = generatedOutline;

        cache = Collections.unmodifiableMap(
                new TreeMap<>(countries)
        );

        log.info(
                "European country map prepared. "
                        + "Total country codes: {}",
                cache.size()
        );
    }

    // --------------------------------------------------
    // Build lightweight GeoJSON for map rendering
    // --------------------------------------------------

    private String buildOutlineJson(
            Collection<Country> countries
    ) {

        List<String> features =
                new ArrayList<>();

        WKTWriter writer = new WKTWriter();

        for (Country country : countries) {

            Geometry simplified =
                    TopologyPreservingSimplifier.simplify(
                            country.geometry(),
                            SIMPLIFICATION_TOLERANCE
                    );

            String feature = db.queryForObject("""
                    SELECT jsonb_build_object(

                        'type', 'Feature',

                        'geometry',
                        ST_AsGeoJSON(
                            ST_GeomFromText(?, 4326),
                            6
                        )::jsonb,

                        'properties',
                        jsonb_build_object(
                            'code', ?::text,
                            'name', ?::text
                        )

                    )::text
                    """,

                    String.class,

                    writer.write(simplified),

                    country.code(),

                    country.name()
            );

            if (feature != null) {

                features.add(feature);
            }
        }

        return "{\"type\":\"FeatureCollection\","
                + "\"features\":["
                + String.join(",", features)
                + "]}";
    }

    // --------------------------------------------------
    // Locate GISCO shapefile
    // --------------------------------------------------

    private Path findShapefile(
            Path directory
    ) throws IOException {

        try (var files = Files.walk(directory)) {

            List<Path> shapefiles = files

                    .filter(Files::isRegularFile)

                    .filter(path ->
                            path.toString()
                                    .toLowerCase(Locale.ROOT)
                                    .endsWith(".shp")
                    )

                    .toList();

            if (shapefiles.size() != 1) {

                throw new IOException(
                        "Expected exactly one GISCO shapefile in: "
                                + directory
                );
            }

            return shapefiles.getFirst();
        }
    }

    // --------------------------------------------------
    // Individual AOI location
    // --------------------------------------------------

    public record AoiBounds(
            double west,
            double south,
            double east,
            double north
    ) {}

    public record AoiLocation(
            long id,
            String code,
            double lat,
            double lon,
            double landPercentage,
            boolean prepared,
            boolean soilgridsDownloaded,
            AoiBounds bounds,
            JsonNode geometry
    ) {}

    /**
     * Resolve a selected AOI independently of the visible map and the
     * cached country outlines. It does not prepare, download or change
     * the AOI. Its original polygon is transformed to WGS84 by the store.
     */
    public Optional<AoiLocation> locateAoi(String code) {
        return store.findAoiByCode(code).map(this::toAoiLocation);
    }

    private AoiLocation toAoiLocation(Map<String, Object> row) {
        try {
            Object value = row.get("geometry_geojson");

            if (!(value instanceof String geometryJson)) {
                throw new IllegalStateException("AOI geometry is unavailable.");
            }

            JsonNode geometry = objectMapper.readTree(geometryJson);

            if (geometry == null || !geometry.isObject()
                    || !"Polygon".equals(geometry.path("type").asText())
                    || !geometry.path("coordinates").isArray()) {
                throw new IllegalStateException("AOI map geometry is unavailable.");
            }

            long id = ((Number) row.get("id")).longValue();
            String code = (String) row.get("code");

            AoiBounds bounds = new AoiBounds(
                    coordinate(row, "west"),
                    coordinate(row, "south"),
                    coordinate(row, "east"),
                    coordinate(row, "north")
            );

            return new AoiLocation(
                    id,
                    code,
                    coordinate(row, "lat"),
                    coordinate(row, "lon"),
                    coordinate(row, "land_percentage"),
                    Boolean.TRUE.equals(row.get("prepared")),
                    Boolean.TRUE.equals(row.get("soilgrids_downloaded")),
                    bounds,
                    geometry
            );
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("AOI map geometry could not be decoded.", exception);
        }
    }

    private static double coordinate(Map<String, Object> row, String name) {
        Object value = row.get(name);

        if (!(value instanceof Number number) || !Double.isFinite(number.doubleValue())) {
            throw new IllegalStateException("AOI map coordinates are unavailable.");
        }

        return number.doubleValue();
    }

    // --------------------------------------------------
    // Country map
    // --------------------------------------------------

    public synchronized String outlines()
            throws Exception {

        load();

        return outlineJson;
    }

    // --------------------------------------------------
    // Original country geometry for AOI selection
    // --------------------------------------------------

    public synchronized String countryWkt(
            String code
    ) throws Exception {

        load();

        if (code == null || code.isBlank()) {

            throw new IllegalArgumentException(
                    "Invalid country code."
            );
        }

        String normalizedCode =
                code.toUpperCase(Locale.ROOT);

        Country country =
                cache.get(normalizedCode);

        if (country == null) {

            throw new IllegalArgumentException(
                    "Unknown country: " + normalizedCode
            );
        }

        return new WKTWriter()
                .write(country.geometry());
    }

    // --------------------------------------------------
    // Available countries
    // --------------------------------------------------

    public synchronized List<Map<String, String>>
    getCountries() throws Exception {

        load();

        return cache.values()
                .stream()
                .map(country -> Map.of(
                        "code", country.code(),
                        "name", country.name()
                ))
                .toList();
    }
}
