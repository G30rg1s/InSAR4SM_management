package InSAR4SMCore.InSAR4SMExecution.Results;

import InSAR4SMCore.InSAR4SMExecution.Configuration
        .InSAR4SMExecutionConfiguration.SatelliteMission;

import InSAR4SMCore.InSAR4SMExecution.Results
        .InSAR4SMResultRepository.ResultFilter;

import InSAR4SMCore.InSAR4SMExecution.Results
        .InSAR4SMResultRepository.ResultsSummary;

import InSAR4SMCore.InSAR4SMExecution.Results
        .InSAR4SMResultService.AdministrativeCoverage;

import InSAR4SMCore.InSAR4SMExecution.Results
        .InSAR4SMResultService.GeographicFilter;

import InSAR4SMCore.InSAR4SMExecution.Results
        .InSAR4SMResultService.ResultDetails;

import InSAR4SMCore.InSAR4SMExecution.Results
        .InSAR4SMResultService.ResultsPage;

import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/results")
public class InSAR4SMResultController {

    private static final int DEFAULT_PAGE_SIZE = 50;

    private static final int MAX_PAGE_SIZE = 1000;

    private final InSAR4SMResultService resultService;

    public InSAR4SMResultController(
            InSAR4SMResultService resultService) {

        this.resultService = resultService;
    }

    /*
     * General results overview.
     */

    @GetMapping("/summary")
    public ResponseEntity<ResultsSummary> getSummary() {

        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(
                        resultService.getSummary()
                );
    }

    /*
     * Search results using scientific and
     * administrative filters.
     */

    @GetMapping
    public ResponseEntity<ResultsPage> searchResults(

            @RequestParam(required = false)
            Long aoiId,

            @RequestParam(required = false)
            String aoiCode,

            @RequestParam(required = false)
            SatelliteMission satelliteMission,

            @RequestParam(required = false)
            UUID jobId,

            @RequestParam(required = false)
            String countryCode,

            @RequestParam(required = false)
            String nuts1Code,

            @RequestParam(required = false)
            String nuts2Code,

            @RequestParam(required = false)
            String nuts3Code,

            @RequestParam(required = false)
            @DateTimeFormat(
                    iso = DateTimeFormat.ISO.DATE
            )
            LocalDate acquisitionFrom,

            @RequestParam(required = false)
            @DateTimeFormat(
                    iso = DateTimeFormat.ISO.DATE
            )
            LocalDate acquisitionTo,

            @RequestParam(defaultValue = "false")
            boolean onlyWithStatistics,

            @RequestParam(defaultValue = "50")
            int limit,

            @RequestParam(defaultValue = "0")
            int offset) {

        validatePagination(limit, offset);

        validateDateRange(
                acquisitionFrom,
                acquisitionTo
        );

        validateAoiCode(aoiCode);

        ResultFilter resultFilter =
                new ResultFilter(

                        aoiId,

                        aoiCode,

                        SatelliteMission.NISAR,

                        jobId,

                        resolveStartDate(
                                acquisitionFrom
                        ),

                        resolveEndDate(
                                acquisitionTo
                        ),

                        onlyWithStatistics
                );

        GeographicFilter geographicFilter =
                new GeographicFilter(

                        countryCode,

                        nuts1Code,

                        nuts2Code,

                        nuts3Code
                );

        ResultsPage results =
                resultService.search(

                        resultFilter,

                        geographicFilter,

                        limit,

                        offset
                );

        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(results);
    }

    /*
     * Detailed information for a single result.
     */

    @GetMapping("/{resultId}")
    public ResponseEntity<ResultDetails> getResult(

            @PathVariable
            UUID resultId) {

        return resultService
                .findDetailsById(resultId)
                .map(result ->

                        ResponseEntity.ok()
                                .cacheControl(
                                        CacheControl.noStore()
                                )
                                .body(result)

                )
                .orElseGet(() ->

                        ResponseEntity.status(HttpStatus.NOT_FOUND)
                                .cacheControl(CacheControl.noStore())
                                .<ResultDetails>build()
                );
    }

    /*
     * Complete acquisition history for an AOI,
     * with pagination.
     */

    @GetMapping("/aoi/{aoiId}")
    public ResponseEntity<ResultsPage> getAoiResults(

            @PathVariable
            long aoiId,

            @RequestParam(required = false)
            SatelliteMission satelliteMission,

            @RequestParam(required = false)
            @DateTimeFormat(
                    iso = DateTimeFormat.ISO.DATE
            )
            LocalDate acquisitionFrom,

            @RequestParam(required = false)
            @DateTimeFormat(
                    iso = DateTimeFormat.ISO.DATE
            )
            LocalDate acquisitionTo,

            @RequestParam(defaultValue = "50")
            int limit,

            @RequestParam(defaultValue = "0")
            int offset) {

        validateAoiId(aoiId);

        validatePagination(limit, offset);

        validateDateRange(
                acquisitionFrom,
                acquisitionTo
        );

        ResultFilter filter =
                new ResultFilter(

                        aoiId,

                        null,

                        SatelliteMission.NISAR,

                        null,

                        resolveStartDate(
                                acquisitionFrom
                        ),

                        resolveEndDate(
                                acquisitionTo
                        ),

                        false
                );

        ResultsPage results =
                resultService.search(

                        filter,

                        null,

                        limit,

                        offset
                );

        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(results);
    }

    /*
     * Administrative regions intersecting an AOI.
     */

    @GetMapping("/aoi/{aoiId}/administrative")
    public ResponseEntity<List<AdministrativeCoverage>>
    getAoiAdministrativeCoverage(

            @PathVariable
            long aoiId) {

        validateAoiId(aoiId);

        List<AdministrativeCoverage> coverage =
                resultService.getAdministrativeCoverage(
                        aoiId
                );

        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(coverage);
    }

    /*
     * Results produced by a specific execution job.
     */

    @GetMapping("/job/{jobId}")
    public ResponseEntity<ResultsPage> getJobResults(

            @PathVariable
            UUID jobId,

            @RequestParam(required = false)
            SatelliteMission satelliteMission,

            @RequestParam(defaultValue = "50")
            int limit,

            @RequestParam(defaultValue = "0")
            int offset) {

        validatePagination(limit, offset);

        ResultFilter filter =
                new ResultFilter(

                        null,

                        null,

                        SatelliteMission.NISAR,

                        jobId,

                        null,

                        null,

                        false
                );

        ResultsPage results =
                resultService.search(

                        filter,

                        null,

                        limit,

                        offset
                );

        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(results);
    }

    /*
     * Frontend configuration.
     */

    @GetMapping("/configuration")
    public ResponseEntity<Map<String, Object>>
    getConfiguration() {

        Map<String, Object> configuration =
                Map.ofEntries(
                        Map.entry("dailyAggregatesEnabled", true),
                        Map.entry("dailyJobFilterEnabled", true),
                        Map.entry("dailyCountryFilterRequired", false),
                        Map.entry("dailyJobFilterAffectsHistory", false),
                        Map.entry("dailyAggregateFields", List.of("aoiId", "aoiCode",
                                "acquisitionDate", "mean", "runCount", "measurementUnit")),
                        Map.entry("dailyResultsRequireFiles", false),

                        Map.entry(
                                "mapEnabled",
                                false
                        ),

                        Map.entry(
                                "numericalResultsEnabled",
                                true
                        ),

                        Map.entry(
                                "administrativeCoverageEnabled",
                                true
                        ),

                        Map.entry(
                                "satelliteMissions",
                                List.of(SatelliteMission.NISAR.name())
                        ),

                        Map.entry(
                                "supportedNutsLevels",
                                List.of(1, 2, 3)
                        ),

                        Map.entry(
                                "countryFilterEnabled",
                                true
                        ),

                        Map.entry(
                                "supportedSampleKinds",
                                List.of("GRID_POINT", "RASTER_PIXEL", "UNKNOWN")
                        ),

                        Map.entry(
                                "samplePercentageRepresentsArea",
                                false
                        ),

                        Map.entry(
                                "sampleStatisticsFields",
                                List.of(
                                        "mean", "minimum", "maximum",
                                        "median", "standardDeviation",
                                        "totalSampleCount", "validSampleCount",
                                        "validSamplePercentage", "sampleKind"
                                )
                        ),

                        Map.entry(
                                "defaultPageSize",
                                DEFAULT_PAGE_SIZE
                        ),

                        Map.entry(
                                "maxPageSize",
                                MAX_PAGE_SIZE
                        ),

                        Map.entry(
                                "displayTimeZone",
                                "Europe/Athens"
                        ),

                        Map.entry(
                                "acquisitionTimeZone",
                                "UTC"
                        ),

                        Map.entry(
                                "dateFormat",
                                "dd/MM/yyyy"
                        ),

                        Map.entry(
                                "dateTimeFormat",
                                "dd/MM/yyyy HH:mm:ss"
                        )
                );

        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(configuration);
    }

    @GetMapping("/daily/aois")
    public ResponseEntity<InSAR4SMResultService.DailyAoiPage> getDailyAois(
            @RequestParam(name = "countryCode", required = false) String countryCode,
            @RequestParam(name = "jobId", required = false) UUID jobId,
            @RequestParam(name = "boundaryId", required = false) Long boundaryId,
            @RequestParam(name = "acquisitionFrom", required = false)
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate acquisitionFrom,
            @RequestParam(name = "acquisitionTo", required = false)
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate acquisitionTo,
            @RequestParam(name = "limit", defaultValue = "50") int limit,
            @RequestParam(name = "offset", defaultValue = "0") int offset) throws Exception {
        validatePagination(limit, offset);
        validateDateRange(acquisitionFrom, acquisitionTo);
        return ResponseEntity.ok().cacheControl(CacheControl.noStore())
                .body(resultService.findDailyAois(jobId, countryCode, boundaryId, acquisitionFrom,
                        acquisitionTo, limit, offset));
    }

    /** Daily scientific results, independent of temporary files and job history. */
    @GetMapping("/daily/aoi/{aoiId}")
    public ResponseEntity<List<InSAR4SMResult.DailyAggregate>> getDailyAoiResults(
            @PathVariable long aoiId,
            @RequestParam(name = "jobId", required = false) UUID jobId,
            @RequestParam(required = false)
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate acquisitionFrom,
            @RequestParam(required = false)
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate acquisitionTo,
            @RequestParam(defaultValue = "50") int limit,
            @RequestParam(defaultValue = "0") int offset) {
        validateAoiId(aoiId);
        validatePagination(limit, offset);
        validateDateRange(acquisitionFrom, acquisitionTo);
        return ResponseEntity.ok().cacheControl(CacheControl.noStore())
                .body(resultService.findDailyAggregates(
                        aoiId, acquisitionFrom, acquisitionTo, limit, offset));
    }

    public record DailySummary(long availableResults, long processedAois) {}

    @GetMapping("/daily/summary")
    public ResponseEntity<DailySummary> getDailySummary() {
        return ResponseEntity.ok().cacheControl(CacheControl.noStore())
                .body(new DailySummary(resultService.countDailyAggregates(),
                        resultService.countDailyAggregateAois()));
    }

    private static Instant resolveStartDate(
            LocalDate date) {

        if (date == null) {

            return null;
        }

        return date.atStartOfDay()
                .toInstant(ZoneOffset.UTC);
    }

    private static Instant resolveEndDate(
            LocalDate date) {

        if (date == null) {

            return null;
        }

        return date.plusDays(1)
                .atStartOfDay()
                .toInstant(ZoneOffset.UTC)
                .minusNanos(1000);
    }

    private static void validateDateRange(
            LocalDate acquisitionFrom,
            LocalDate acquisitionTo) {

        if (acquisitionFrom != null
                && acquisitionTo != null

                && acquisitionFrom.isAfter(
                acquisitionTo
        )) {

            throw new IllegalArgumentException(
                    "Acquisition start date cannot "
                            + "be after end date."
            );
        }
    }

    private static void validatePagination(
            int limit,
            int offset) {

        if (limit < 1 || limit > MAX_PAGE_SIZE) {

            throw new IllegalArgumentException(
                    "Page size must be between 1 and "
                            + MAX_PAGE_SIZE + "."
            );
        }

        if (offset < 0) {

            throw new IllegalArgumentException(
                    "Page offset cannot be negative."
            );
        }
    }

    private static void validateAoiId(
            long aoiId) {

        if (aoiId <= 0) {

            throw new IllegalArgumentException(
                    "Invalid AOI ID."
            );
        }
    }

    private static void validateAoiCode(
            String aoiCode) {

        if (aoiCode == null || aoiCode.isBlank()) {

            return;
        }

        if (!aoiCode.trim()
                .toUpperCase(java.util.Locale.ROOT)
                .matches("AOI-\\d+-\\d+")) {

            throw new IllegalArgumentException(
                    "Invalid AOI code."
            );
        }
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, Object>>
    handleInvalidRequest(
            IllegalArgumentException exception) {

        String message =
                exception.getMessage() == null

                        ? "Invalid results request."

                        : exception.getMessage();

        return ResponseEntity
                .status(HttpStatus.BAD_REQUEST)
                .cacheControl(CacheControl.noStore())
                .body(

                        Map.of(

                                "status", 400,

                                "error", "Bad Request",

                                "message", message,

                                "timestamp",
                                Instant.now().toString()
                        )
                );
    }

    @ExceptionHandler({
            org.springframework.web.method.annotation
                    .MethodArgumentTypeMismatchException.class,

            org.springframework.web.bind
                    .MissingServletRequestParameterException.class
    })
    public ResponseEntity<Map<String, Object>>
    handleInvalidParameter(Exception exception) {

        return ResponseEntity
                .status(HttpStatus.BAD_REQUEST)
                .cacheControl(CacheControl.noStore())
                .body(

                        Map.of(

                                "status", 400,

                                "error", "Bad Request",

                                "message",
                                "Invalid or missing request parameter.",

                                "timestamp",
                                Instant.now().toString()
                        )
                );
    }
}

