package InSAR4SMCore.InSAR4SMDataAcquisition.AdministrativeBoundaries;

import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.AOICoordinateService;
import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.AOIGeographicDataReader;
import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressService;
import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressSnapshot;
import lombok.RequiredArgsConstructor;
import org.geotools.api.feature.simple.SimpleFeature;
import org.geotools.api.filter.Filter;
import org.geotools.geometry.jts.JTS;
import org.geotools.referencing.CRS;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.prep.PreparedGeometryFactory;
import org.locationtech.jts.geom.util.GeometryFixer;
import org.locationtech.jts.geom.util.PolygonExtracter;
import org.locationtech.jts.io.WKBWriter;
import org.locationtech.jts.operation.overlayng.OverlayNG;
import org.locationtech.jts.operation.overlayng.OverlayNGRobust;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

/** ONS December 2024 upper-tier geography adapter. Preparation is read-only. */
@Service
@RequiredArgsConstructor
public class UKAdministrativeBoundaryService {

    public static final String PROGRESS_KEY = "administrative-uk-preparation";
    public static final String COUNTRIES_KEY = "administrative-uk-countries-read";
    public static final String COUNTIES_KEY = "administrative-uk-counties-read";
    public static final String DISTRICTS_KEY = "administrative-uk-districts-read";
    public static final String COUNTRY_CODE = UKAdministrativeBoundaryDataService.COUNTRY_CODE;
    public static final String SOURCE = UKAdministrativeBoundaryDataService.SOURCE;

    private static final String ENGLAND = "E92000001";
    private static final Set<String> COUNTRIES = Set.of(
            ENGLAND, "S92000003", "W92000004", "N92000002");

    private final UKAdministrativeBoundaryDataService dataService;
    private final AOIGeographicDataReader reader;
    private final AOICoordinateService coordinateService;
    private final ProgressService progressService;
    private final JdbcTemplate db;

    record PreparedBoundary(String code, String name, int level,
                            String type, String parentCode, boolean municipality,
                            MultiPolygon geometry) {}

    private record SourceBoundary(String code, String name, MultiPolygon geometry) {}

    /** Compatibility overload: regional acquisition no longer requires lookup CSVs. */
    List<PreparedBoundary> prepareBoundaries(Path unusedCountryLookup, Path unusedCountyLookup,
                                             Geometry studyArea) throws IOException {
        return prepareBoundaries(studyArea);
    }

    List<PreparedBoundary> prepareBoundaries(Geometry studyArea) throws IOException {
        if (!dataService.isAvailable()) {
            throw new IOException("ONS regional geometry datasets are incomplete.");
        }
        if (studyArea == null || studyArea.isEmpty() || studyArea.getSRID() != 4326) {
            throw new IllegalArgumentException("Expected the existing EPSG:4326 study area.");
        }
        for (String key : List.of(COUNTRIES_KEY, COUNTIES_KEY, DISTRICTS_KEY)) {
            progressService.clear(key);
        }
        progressService.start(PROGRESS_KEY, "Preparing ONS regional hierarchy", 2, "steps");
        try {
            var countries = readDataset(UKAdministrativeBoundaryDataService.Dataset.COUNTRIES,
                    "CTRY24CD", "CTRY24NM", COUNTRIES_KEY, studyArea);
            if (!countries.keySet().equals(COUNTRIES)) {
                throw new IOException("ONS country codes do not match the four expected countries.");
            }
            progressService.update(PROGRESS_KEY, 1, "ONS countries read");
            var counties = readDataset(UKAdministrativeBoundaryDataService.Dataset.COUNTIES_AND_UNITARY_AUTHORITIES,
                    "CTYUA24CD", "CTYUA24NM", COUNTIES_KEY, studyArea);
            if (counties.isEmpty()) throw new IOException("Empty ONS upper-tier dataset.");
            List<PreparedBoundary> result = new ArrayList<>();
            Set<String> included = new HashSet<>();
            for (SourceBoundary country : countries.values()) {
                addIfInside(result, included, country, 1, "Constituent country", null, false);
            }
            Set<String> covered = new HashSet<>();
            for (SourceBoundary county : counties.values()) {
                String type = regionalType(county.code());
                String parent = switch (county.code().charAt(0)) {
                    case 'E' -> ENGLAND;
                    case 'S' -> "S92000003";
                    case 'W' -> "W92000004";
                    case 'N' -> "N92000002";
                    default -> throw new IOException("Unknown ONS country prefix: " + county.code());
                };
                covered.add(parent);
                addIfInside(result, included, county, 2, type, parent, false);
            }
            if (!covered.equals(COUNTRIES) || result.stream().noneMatch(r -> r.level() == 2)) {
                throw new IOException("Incomplete ONS upper-tier coverage.");
            }
            progressService.update(PROGRESS_KEY, 2, "ONS regional hierarchy prepared");
            progressService.complete(PROGRESS_KEY, "ONS regional hierarchy prepared: " + result.size()
                    + " boundaries inside study area; not yet committed.");
            return List.copyOf(result);
        } catch (IOException | RuntimeException ex) {
            progressService.fail(PROGRESS_KEY, Objects.toString(ex.getMessage(), "ONS preparation failed."));
            throw ex;
        }
    }

    private static String regionalType(String code) throws IOException {
        return switch (code.substring(0, 3)) {
            case "E10" -> "Administrative county";
            case "E11" -> "Metropolitan county";
            case "E08" -> "Metropolitan district";
            case "E06" -> "Unitary authority (upper tier)";
            case "E09" -> code.equals("E09000001") ? "City of London" : "London borough (upper tier)";
            case "S12" -> "Council area";
            case "W06" -> "Principal area";
            case "N09" -> "Local government district";
            default -> throw new IOException("Unsupported ONS upper-tier code: " + code);
        };
    }

    private static void addIfInside(List<PreparedBoundary> rows, Set<String> included,
                                    SourceBoundary source, int level, String type,
                                    String parentCode, boolean municipality) throws IOException {
        if (source.geometry() == null) return; // genuinely outside existing study area
        if (parentCode != null && !included.contains(parentCode)) {
            throw new IOException("Clipped parent is unavailable: " + parentCode + " for " + source.code());
        }
        if (!included.add(source.code())) throw new IOException("Duplicate ONS code: " + source.code());
        rows.add(new PreparedBoundary(source.code(), source.name(), level, type,
                parentCode, municipality, source.geometry()));
    }

    private Map<String, SourceBoundary> readDataset(UKAdministrativeBoundaryDataService.Dataset dataset,
                                                    String codeField, String nameField,
                                                    String progressKey, Geometry studyArea) throws IOException {
        Path shape = dataService.getShapefile(dataset);
        Charset charset = shapefileCharset(shape);
        Map<String, SourceBoundary> result = new TreeMap<>();
        reader.readFeatures(dataService.getDatasetDirectory(dataset), Filter.INCLUDE, feature -> {
            checkInterrupted();
            String code = attribute(feature, codeField);
            if (!code.matches("[ENSW][0-9]{8}")) {
                throw new IllegalArgumentException("Invalid ONS code: " + code);
            }
            String name = attribute(feature, nameField);
            if (name.codePoints().anyMatch(c -> c == 0xfffd || (c >= 0x80 && c <= 0x9f))) {
                throw new IllegalArgumentException("Invalid decoded ONS name for " + code);
            }
            MultiPolygon geometry = prepareGeometry(feature, studyArea);
            if (result.putIfAbsent(code, new SourceBoundary(code, name, geometry)) != null) {
                throw new IllegalArgumentException("Duplicate ONS feature code: " + code);
            }
        }, progressKey, charset);
        return result;
    }

    private static Charset shapefileCharset(Path shape) throws IOException {
        String filename = shape.getFileName().toString();
        String cpg = filename.substring(0, filename.length() - 4) + ".cpg";
        try (var files = Files.list(shape.getParent())) {
            var matches = files.filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().equalsIgnoreCase(cpg)).toList();
            if (matches.size() > 1) throw new IOException("Ambiguous ONS CPG file: " + shape);
            if (matches.isEmpty()) return StandardCharsets.UTF_8; // explicit export fallback; verify on first run
            String encoding = Files.readString(matches.getFirst(), StandardCharsets.UTF_8)
                    .replace("\uFEFF", "").trim();
            if (encoding.equals("65001")) return StandardCharsets.UTF_8;
            if (encoding.equals("1252")) return Charset.forName("windows-1252");
            try {
                return Charset.forName(encoding);
            } catch (IllegalArgumentException ex) {
                throw new IOException("Unsupported ONS CPG encoding: " + encoding, ex);
            }
        }
    }

    private MultiPolygon prepareGeometry(SimpleFeature feature, Geometry studyArea) {
        if (!(feature.getDefaultGeometry() instanceof Geometry original)
                || original.isEmpty() || original.getDimension() != 2) {
            throw new IllegalArgumentException("Missing polygon geometry: " + feature.getID());
        }
        var sourceCRS = feature.getFeatureType().getCoordinateReferenceSystem();
        if (sourceCRS == null) throw new IllegalArgumentException("Missing ONS CRS: " + feature.getID());
        try {
            // Read the actual .prj rather than relabelling British National Grid as WGS84.
            var to4326 = CRS.findMathTransform(sourceCRS, CRS.decode("EPSG:4326", true), true);
            Geometry geographic = GeometryFixer.fix(JTS.transform(GeometryFixer.fix(original), to4326));
            geographic.setSRID(4326);
            if (geographic.isEmpty() || geographic.getArea() <= 0) {
                throw new IllegalArgumentException("Invalid ONS polygon: " + feature.getID());
            }
            var prepared = PreparedGeometryFactory.prepare(studyArea);
            if (!prepared.intersects(geographic)) return null;
            if (!prepared.covers(geographic)) {
                geographic = OverlayNGRobust.overlay(geographic, studyArea, OverlayNG.INTERSECTION);
            }
            if (geographic.isEmpty() || geographic.getArea() <= 0) return null;
            geographic.setSRID(4326);
            Geometry projected = GeometryFixer.fix(coordinateService.toEuropeanCRS(geographic));
            List<Polygon> polygons = new ArrayList<>();
            for (Object part : PolygonExtracter.getPolygons(projected)) polygons.add((Polygon) part);
            MultiPolygon multi = projected.getFactory().createMultiPolygon(polygons.toArray(Polygon[]::new));
            multi.setSRID(3035);
            if (multi.isEmpty() || !multi.isValid() || multi.getArea() <= 0) {
                throw new IllegalArgumentException("Invalid projected ONS polygon: " + feature.getID());
            }
            return multi;
        } catch (Exception ex) {
            throw new IllegalStateException("ONS CRS/geometry processing failed: " + feature.getID(), ex);
        }
    }

    private static String attribute(SimpleFeature feature, String field) {
        Object value = feature.getAttribute(field);
        if (value == null || value.toString().isBlank()) {
            throw new IllegalArgumentException("Missing " + field + " in " + feature.getID());
        }
        return value.toString().trim();
    }

    /** Read ONS UTF-8 CSV lookup exports, supporting quoted commas and escaped quotes. */
    static Map<String, String> readLookup(Path file, String parentField, boolean allowBlank) throws IOException {
        Map<String, String> result = new TreeMap<>();
        try (var input = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            String first = input.readLine();
            if (first == null) throw new IOException("Empty ONS lookup: " + file);
            List<String> header = parseCsvLine(first.replace("\uFEFF", ""));
            int lad = header.indexOf("LAD24CD"), parent = header.indexOf(parentField);
            if (lad < 0 || parent < 0 || new HashSet<>(header).size() != header.size()) {
                throw new IOException("Invalid ONS lookup header: " + file);
            }
            String line;
            while ((line = input.readLine()) != null) {
                checkInterrupted();
                if (line.isBlank()) continue;
                List<String> row = parseCsvLine(line);
                if (row.size() != header.size()) throw new IOException("Invalid ONS CSV row: " + file);
                String childCode = row.get(lad), parentCode = row.get(parent);
                if (!childCode.matches("[ENSW][0-9]{8}")) throw new IOException("Invalid LAD code: " + childCode);
                if (allowBlank && parentCode.isBlank()) continue;
                if (!parentCode.matches("[ENSW][0-9]{8}")) throw new IOException("Invalid parent code: " + parentCode);
                String previous = result.putIfAbsent(childCode, parentCode);
                if (previous != null && !previous.equals(parentCode)) {
                    throw new IOException("Conflicting ONS lookup parents for " + childCode);
                }
            }
        }
        if (result.isEmpty()) throw new IOException("ONS lookup contains no mappings: " + file);
        return result;
    }

    static List<String> parseCsvLine(String line) throws IOException {
        List<String> fields = new ArrayList<>();
        StringBuilder field = new StringBuilder();
        boolean quoted = false, closed = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (quoted) {
                if (c == '"') {
                    if (i + 1 < line.length() && line.charAt(i + 1) == '"') { field.append('"'); i++; }
                    else { quoted = false; closed = true; }
                } else field.append(c);
            } else if (c == ',') {
                fields.add(field.toString().trim()); field.setLength(0); closed = false;
            } else if (c == '"' && field.length() == 0 && !closed) {
                quoted = true;
            } else if (closed || c == '"') {
                throw new IOException("Invalid quoted ONS CSV field.");
            } else field.append(c);
        }
        if (quoted) throw new IOException("Unclosed or multiline ONS CSV field.");
        fields.add(field.toString().trim());
        return fields;
    }

    /** Called only by the owning importer inside its database transaction. */
    long storePrepared(List<PreparedBoundary> rows) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("ONS storage requires the administrative import transaction.");
        }
        if (rows == null || rows.isEmpty()) throw new IllegalArgumentException("No prepared ONS rows.");
        Map<String, Long> ids = new HashMap<>();
        WKBWriter writer = new WKBWriter(2);
        for (PreparedBoundary row : rows) {
            checkInterrupted();
            Long parentId = row.parentCode() == null ? null : ids.get(row.parentCode());
            if (row.parentCode() != null && parentId == null || ids.containsKey(row.code())) {
                throw new IllegalArgumentException("Invalid prepared ONS hierarchy: " + row.code());
            }
            Long id = db.queryForObject("""
                    INSERT INTO administrative_boundaries
                        (source_id, source, country_code, name, name_en, admin_level,
                         administrative_type, parent_id, municipality, geometry)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ST_GeomFromWKB(?, 3035))
                    ON CONFLICT (source, source_id, country_code) DO UPDATE SET
                        name = EXCLUDED.name, name_en = EXCLUDED.name_en,
                        admin_level = EXCLUDED.admin_level,
                        administrative_type = EXCLUDED.administrative_type,
                        parent_id = EXCLUDED.parent_id, municipality = EXCLUDED.municipality,
                        geometry = EXCLUDED.geometry
                    RETURNING id
                    """, Long.class, row.code(), SOURCE, COUNTRY_CODE, row.name(), row.name(),
                    row.level(), row.type(), parentId, row.municipality(), writer.write(row.geometry()));
            if (id == null) throw new IllegalStateException("ONS upsert returned no id: " + row.code());
            ids.put(row.code(), id);
        }
        Long stored = db.queryForObject("""
                SELECT count(*) FROM administrative_boundaries WHERE source = ? AND country_code = ? AND municipality = false
                """, Long.class, SOURCE, COUNTRY_CODE);
        if (stored == null || stored != ids.size()) {
            // Do not silently delete previously stored records or publish stale rows.
            throw new IllegalStateException("Stored ONS row count differs from prepared hierarchy.");
        }
        return ids.size();
    }

    public Map<String, Object> getDetailedProgress() {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("ukAdministrativePreparation", progressService.get(PROGRESS_KEY));
        result.put("ukCountriesImport", label(COUNTRIES_KEY, "UK countries - Read"));
        result.put("ukCountiesImport", label(COUNTIES_KEY, "UK counties - Read"));
        return result;
    }

    private ProgressSnapshot label(String key, String title) {
        ProgressSnapshot p = progressService.get(key);
        if (p == null) return null;
        return new ProgressSnapshot(p.key(), title, p.status(), p.processed(), p.total(),
                p.unit(), p.percentage(), p.unitsPerSecond(), p.elapsedSeconds(),
                p.estimatedRemainingSeconds(), p.message());
    }

    private static void checkInterrupted() {
        if (Thread.currentThread().isInterrupted()) {
            throw new IllegalStateException("ONS administrative processing interrupted.");
        }
    }
}
