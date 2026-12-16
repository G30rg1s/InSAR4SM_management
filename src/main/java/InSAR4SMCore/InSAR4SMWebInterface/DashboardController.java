package InSAR4SMCore.InSAR4SMWebInterface;

import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.AOIService;
import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.AOILandGeometryService;
import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.AOIGridGenerator;
import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.GISCODataService;
import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.OSMLandDataService;

import InSAR4SMCore.InSAR4SMDataAcquisition.AdministrativeBoundaries.AdministrativeBoundaryService;

import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressService;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.*;
import org.springframework.http.*;

import java.util.*;

@Slf4j
@Controller
@RequiredArgsConstructor
public class DashboardController {

    private final DashboardStore store;
    private final DashboardGeography geography;
    private final DashboardJobs jobs;

    private final AOIService aoiService;
    private final AOILandGeometryService landGeometryService;
    private final AOIGridGenerator gridGenerator;

    private final GISCODataService giscoDataService;
    private final OSMLandDataService osmLandDataService;

    private final AdministrativeBoundaryService
            administrativeBoundaryService;

    private final ProgressService progressService;

    // --------------------------------------------------
    // Dashboard page
    // --------------------------------------------------

    @GetMapping({"/", "/dashboard"})
    public String home() {

        return "insar4sm-dashboard";
    }

    // --------------------------------------------------
    // Overview
    // --------------------------------------------------

    @GetMapping("/api/dashboard/overview")
    @ResponseBody
    public Map<String, Object> overview() {

        return store.overview();
    }

    // --------------------------------------------------
    // AOI inventory
    // --------------------------------------------------

    @GetMapping("/api/dashboard/inventory")
    @ResponseBody
    public List<Map<String, Object>> inventory(

            @RequestParam(defaultValue = "all")
            String filter,

            @RequestParam(defaultValue = "")
            String search,

            @RequestParam(defaultValue = "0")
            int page

    ) {

        if (page < 0 || search.length() > 100) {

            throw new IllegalArgumentException(
                    "Invalid inventory filter."
            );
        }

        return store.inventory(
                filter,
                search,
                page
        );
    }

    // --------------------------------------------------
    // Find an individual AOI by its stable code
    // --------------------------------------------------

    @GetMapping("/api/dashboard/aois/by-code")
    @ResponseBody
    public ResponseEntity<?> aoiByCode(
            @RequestParam("code") String code
    ) {

        if (!aoiService.isInitialized() || aoiService.isInitializing()) {

            throw new IllegalStateException(
                    "Initialize the European AOI grid first."
            );
        }

        Optional<DashboardGeography.AoiLocation> location =
                geography.locateAoi(code);

        if (location.isEmpty()) {

            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(Map.of("message", "AOI not found: " + code.trim()));
        }

        return ResponseEntity.ok(location.get());
    }

    // --------------------------------------------------
    // Geographic boundaries
    // --------------------------------------------------

    @GetMapping(
            value = "/api/dashboard/countries",
            produces = MediaType.APPLICATION_JSON_VALUE
    )
    @ResponseBody
    public String countries() throws Exception {

        if (!giscoDataService.isAvailable()) {

            return """
                    {
                        "type": "FeatureCollection",
                        "features": []
                    }
                    """;
        }

        return geography.outlines();
    }

    // --------------------------------------------------
    // Country AOI selection
    // --------------------------------------------------

    @GetMapping(
            "/api/dashboard/countries/{code}/aois"
    )
    @ResponseBody
    public List<Long> countryIds(
            @PathVariable String code
    ) throws Exception {

        if (!giscoDataService.isAvailable()) {

            throw new IllegalStateException(
                    "GISCO country boundaries are not available."
            );
        }

        if (!aoiService.isInitialized()) {

            return List.of();
        }

        return store.idsInCountry(
                geography.countryWkt(code)
        );
    }

    // --------------------------------------------------
    // Administrative boundary children
    // --------------------------------------------------

    @GetMapping(
            "/api/dashboard/administrative/{code}/children"
    )
    @ResponseBody
    public List<AdministrativeBoundaryService.BoundaryOption>
    administrativeChildren(

            @PathVariable String code,

            @RequestParam(required = false)
            Long parentId

    ) {

        if (parentId != null && parentId <= 0) {

            throw new IllegalArgumentException(
                    "Invalid parent boundary ID."
            );
        }

        return administrativeBoundaryService
                .getChildren(
                        code,
                        parentId
                );
    }

    // --------------------------------------------------
    // Administrative boundary geometry
    // --------------------------------------------------

    @GetMapping(
            value = "/api/dashboard/administrative/{id}/geometry",
            produces = MediaType.APPLICATION_JSON_VALUE
    )
    @ResponseBody
    public String administrativeGeometry(

            @PathVariable Long id

    ) {

        return administrativeBoundaryService
                .getBoundaryGeoJson(id);
    }

    // --------------------------------------------------
    // Administrative boundary AOI selection
    // --------------------------------------------------

    @GetMapping(
            "/api/dashboard/administrative/{id}/aois"
    )
    @ResponseBody
    public List<Long> administrativeAOIs(

            @PathVariable Long id

    ) {

        // Validate that the requested boundary exists.

        administrativeBoundaryService.getBoundary(id);

        if (!aoiService.isInitialized()) {

            return List.of();
        }

        return store.idsInAdministrativeBoundary(id);
    }

    // --------------------------------------------------
    // Administrative coverage
    // --------------------------------------------------

    @GetMapping(
            "/api/dashboard/administrative/{code}/coverage"
    )
    @ResponseBody
    public AdministrativeBoundaryService.CountryCoverage
    administrativeCoverage(

            @PathVariable String code

    ) {

        return administrativeBoundaryService
                .getCountryCoverage(code);
    }

    // --------------------------------------------------
    // Visible AOI map cells
    // --------------------------------------------------

    @GetMapping(
            value = "/api/dashboard/cells",
            produces = MediaType.APPLICATION_JSON_VALUE
    )
    @ResponseBody
    public String cells(

            @RequestParam double west,
            @RequestParam double south,
            @RequestParam double east,
            @RequestParam double north

    ) {

        if (!Double.isFinite(west)
                || !Double.isFinite(south)
                || !Double.isFinite(east)
                || !Double.isFinite(north)
                || west >= east
                || south >= north
                || west < -45
                || east > 85
                || south < 25
                || north > 85
                || east - west > 25
                || north - south > 15) {

            throw new IllegalArgumentException(
                    "Zoom in to view individual AOIs."
            );
        }

        if (!aoiService.isInitialized()) {

            return """
                    {
                        "type": "FeatureCollection",
                        "limited": false,
                        "features": []
                    }
                    """;
        }

        Map<String, Object> result =
                store.cells(
                        west,
                        south,
                        east,
                        north
                );

        long count =
                ((Number) result.get("n"))
                        .longValue();

        boolean limited = count > 6000;

        return """
                {
                    "type": "FeatureCollection",
                    "limited": %s,
                    "features": %s
                }
                """.formatted(
                limited,
                limited
                        ? "[]"
                        : result.get("features")
        );
    }

    // --------------------------------------------------
    // Availability and button dependencies
    // --------------------------------------------------

    @GetMapping("/api/dashboard/availability")
    @ResponseBody
    public Map<String, Object> availability() {

        return jobs.getDashboardAvailability();
    }

    // --------------------------------------------------
    // Legacy job endpoint
    // --------------------------------------------------

    @GetMapping("/api/dashboard/jobs")
    @ResponseBody
    public DashboardJobs.Status job() {

        return jobs.status();
    }

    // --------------------------------------------------
    // All independent jobs
    // --------------------------------------------------

    @GetMapping("/api/dashboard/jobs/all-status")
    @ResponseBody
    public List<DashboardJobs.JobSnapshot> allJobs() {

        return jobs.getAllJobs();
    }

    // --------------------------------------------------
    // Individual job status
    // --------------------------------------------------

    @GetMapping("/api/dashboard/jobs/status/{key}")
    @ResponseBody
    public DashboardJobs.JobSnapshot jobStatus(
            @PathVariable String key
    ) {

        Set<String> validKeys = Set.of(
                DashboardJobs.GISCO_JOB,
                DashboardJobs.OSM_JOB,
                DashboardJobs.GRID_JOB,
                DashboardJobs.ADMINISTRATIVE_JOB,
                DashboardJobs.AOI_SELECTED_JOB,
                DashboardJobs.AOI_ALL_JOB,
                DashboardJobs.SOILGRIDS_SELECTED_JOB,
                DashboardJobs.SOILGRIDS_ALL_JOB
        );

        if (!validKeys.contains(key)) {

            throw new IllegalArgumentException(
                    "Unknown job: " + key
            );
        }

        return jobs.getJob(key);
    }

    // --------------------------------------------------
    // Detailed geographic initialization progress
    // --------------------------------------------------

    @GetMapping("/api/dashboard/progress/geographic")
    @ResponseBody
    public Map<String, Object> geographicProgress() {

        Map<String, Object> result =
                new LinkedHashMap<>();

        // GISCO download and extraction.

        result.put(
                "giscoDownload",
                giscoDataService.getDownloadProgress()
        );

        result.put(
                "giscoExtraction",
                giscoDataService.getExtractionProgress()
        );

        // OSM download and extraction.

        result.put(
                "osmDownload",
                osmLandDataService.getDownloadProgress()
        );

        result.put(
                "osmExtraction",
                osmLandDataService.getExtractionProgress()
        );

        // European AOI initialization.

        result.put(
                "initialization",
                aoiService.getProgress()
        );

        result.put(
                "boundaryProcessing",
                aoiService.getBoundaryProgress()
        );

        result.put(
                "landProcessing",
                landGeometryService.getProgress()
        );

        result.put(
                "gridGeneration",
                gridGenerator.getProgress()
        );

        result.put(
                "databaseStorage",
                aoiService.getStorageProgress()
        );

        // Administrative boundaries.
        // Reuse the existing ProgressService snapshots.

        result.putAll(
                jobs.getAdministrativeProgress()
        );

        return result;
    }

    // --------------------------------------------------
    // Detailed administrative boundary progress
    // --------------------------------------------------

    @GetMapping("/api/dashboard/progress/administrative")
    @ResponseBody
    public Map<String, Object> administrativeProgress() {

        return jobs.getAdministrativeProgress();
    }

    // --------------------------------------------------
    // All progress snapshots
    // --------------------------------------------------

    @GetMapping("/api/dashboard/progress")
    @ResponseBody
    public Object allProgress() {

        return progressService.getAll();
    }

    // --------------------------------------------------
    // Combined acquisition state
    // --------------------------------------------------

    @GetMapping("/api/dashboard/acquisition-state")
    @ResponseBody
    public Map<String, Object> acquisitionState() {

        Map<String, Object> result =
                new LinkedHashMap<>();

        result.put(
                "availability",
                jobs.getDashboardAvailability()
        );

        result.put(
                "jobs",
                jobs.getAllJobs()
        );

        result.put(
                "geographicProgress",
                geographicProgress()
        );

        result.put(
                "overview",
                store.overview()
        );

        return result;
    }

    // --------------------------------------------------
    // Download GISCO
    // --------------------------------------------------

    @PostMapping({
            "/api/dashboard/jobs/boundaries",
            "/api/dashboard/jobs/gisco"
    })
    @ResponseBody
    public ResponseEntity<DashboardJobs.Status> downloadGISCO() {

        return ResponseEntity.accepted()
                .body(
                        jobs.downloadGISCO()
                );
    }

    // --------------------------------------------------
    // Download OSM
    // --------------------------------------------------

    @PostMapping("/api/dashboard/jobs/osm")
    @ResponseBody
    public ResponseEntity<DashboardJobs.Status> downloadOSM() {

        return ResponseEntity.accepted()
                .body(
                        jobs.downloadOSM()
                );
    }

    // --------------------------------------------------
    // Initialize European grid
    // --------------------------------------------------

    @PostMapping("/api/dashboard/jobs/grid")
    @ResponseBody
    public ResponseEntity<DashboardJobs.Status> grid() {

        return ResponseEntity.accepted()
                .body(
                        jobs.initializeGrid()
                );
    }

    // --------------------------------------------------
    // Download administrative boundaries
    // --------------------------------------------------

    @PostMapping(
            "/api/dashboard/jobs/administrative"
    )
    @ResponseBody
    public ResponseEntity<DashboardJobs.Status>
    downloadAdministrativeBoundaries() {

        return ResponseEntity.accepted()
                .body(
                        jobs.downloadAdministrativeBoundaries()
                );
    }

    // --------------------------------------------------
    // Selected AOI request
    // --------------------------------------------------

    public record Selection(
            List<Long> ids
    ) {}

    private List<Long> validateSelection(
            Selection body
    ) {

        if (body == null
                || body.ids() == null
                || body.ids().isEmpty()) {

            throw new IllegalArgumentException(
                    "Select at least one AOI."
            );
        }

        if (body.ids().stream()
                .anyMatch(id -> id == null || id <= 0)) {

            throw new IllegalArgumentException(
                    "Invalid AOI identifier."
            );
        }

        return List.copyOf(
                new LinkedHashSet<>(body.ids())
        );
    }

    // --------------------------------------------------
    // Download selected AOIs
    // --------------------------------------------------

    @PostMapping({
            "/api/dashboard/jobs/selected",
            "/api/dashboard/jobs/aoi/selected"
    })
    @ResponseBody
    public ResponseEntity<DashboardJobs.Status> selected(
            @RequestBody Selection body
    ) {

        List<Long> ids =
                validateSelection(body);

        return ResponseEntity.accepted()
                .body(
                        jobs.prepareSelected(ids)
                );
    }

    // --------------------------------------------------
    // Download all European AOIs
    // --------------------------------------------------

    @PostMapping({
            "/api/dashboard/jobs/all",
            "/api/dashboard/jobs/aoi/all"
    })
    @ResponseBody
    public ResponseEntity<DashboardJobs.Status> all() {

        return ResponseEntity.accepted()
                .body(
                        jobs.prepareAll()
                );
    }

    // --------------------------------------------------
    // Download selected SoilGrids
    // --------------------------------------------------

    @PostMapping(
            "/api/dashboard/jobs/soilgrids/selected"
    )
    @ResponseBody
    public ResponseEntity<DashboardJobs.Status> selectedSoilGrids(
            @RequestBody Selection body
    ) {

        List<Long> ids =
                validateSelection(body);

        return ResponseEntity.accepted()
                .body(
                        jobs.downloadSelectedSoilGrids(ids)
                );
    }

    // --------------------------------------------------
    // Download all European SoilGrids
    // --------------------------------------------------

    @PostMapping(
            "/api/dashboard/jobs/soilgrids/all"
    )
    @ResponseBody
    public ResponseEntity<DashboardJobs.Status> allSoilGrids() {

        return ResponseEntity.accepted()
                .body(
                        jobs.downloadAllSoilGrids()
                );
    }

    // --------------------------------------------------
    // Invalid request
    // --------------------------------------------------

    @ExceptionHandler(
            IllegalArgumentException.class
    )
    @ResponseBody
    public ResponseEntity<Map<String, String>> bad(
            IllegalArgumentException ex
    ) {

        return ResponseEntity.badRequest()
                .body(
                        Map.of(
                                "message",
                                Objects.toString(
                                        ex.getMessage(),
                                        "Invalid request"
                                )
                        )
                );
    }

    // --------------------------------------------------
    // Dependency or execution conflict
    // --------------------------------------------------

    @ExceptionHandler(
            IllegalStateException.class
    )
    @ResponseBody
    public ResponseEntity<Map<String, String>> conflict(
            IllegalStateException ex
    ) {

        return ResponseEntity.status(
                        HttpStatus.CONFLICT
                )
                .body(
                        Map.of(
                                "message",
                                Objects.toString(
                                        ex.getMessage(),
                                        "Operation unavailable"
                                )
                        )
                );
    }

    // --------------------------------------------------
    // Unexpected application failure
    // --------------------------------------------------

    @ExceptionHandler(Exception.class)
    @ResponseBody
    public ResponseEntity<Map<String, String>> failure(
            Exception ex
    ) {

        log.error(
                "Dashboard request failed.",
                ex
        );

        return ResponseEntity.status(
                        HttpStatus.INTERNAL_SERVER_ERROR
                )
                .body(
                        Map.of(
                                "message",
                                "Unexpected error. Check management logs."
                        )
                );
    }
}