package InSAR4SMCore.InSAR4SMDataAcquisition.AOI;

import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressService;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.geotools.api.filter.Filter;

import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.util.GeometryFixer;
import org.locationtech.jts.operation.overlayng.OverlayNG;
import org.locationtech.jts.operation.overlayng.OverlayNGRobust;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

@Slf4j
@Service
@RequiredArgsConstructor
public class EuropeBoundaryService {

    public static final String PROGRESS_KEY =
            "european-boundary-reading";

    public static final Set<String> EUROPE_COUNTRY_CODES = Set.of(
            "AL", "AD", "AT", "BE", "BA",
            "BG", "BY", "HR", "CY", "CZ",
            "DK", "EE", "FI", "FR", "DE",
            "EL", "GR", "HU", "IS", "IE",
            "IT", "XK", "LV", "LI", "LT",
            "LU", "MT", "MD", "MC", "ME",
            "NL", "MK", "NO", "PL", "PT",
            "RO", "SM", "RS", "SK", "SI",
            "ES", "SE", "CH", "UA", "UK",
            "GB", "VA", "FO", "GI", "GG",
            "JE", "IM", "AX", "SJ"
    );

    private static final Geometry EUROPE_EXTENT =
            new GeometryFactory().toGeometry(
                    new Envelope(
                            -32.0, 40.0,
                            34.0, 82.0
                    )
            );

    private final GISCODataService giscoDataService;
    private final AOIGeographicDataReader geographicDataReader;
    private final ProgressService progressService;

    private Geometry cachedBoundary;

    public synchronized Geometry loadBoundary()
            throws IOException {

        if (!giscoDataService.isAvailable()) {

            invalidateCache();

            throw new IOException(
                    "GISCO country boundaries are not available. "
                            + "Download GISCO first."
            );
        }

        if (cachedBoundary != null) {

            log.debug("Using cached European boundary.");

            return cachedBoundary.copy();
        }

        progressService.start(
                PROGRESS_KEY,
                "Preparing European boundary",
                -1,
                "features"
        );

        try {

            var directory =
                    giscoDataService.getExtractedDirectory();

            List<Geometry> geometries =
                    new ArrayList<>();

            log.info(
                    "Building European study area from GISCO."
            );

            geographicDataReader.readFeatures(
                    directory,
                    Filter.INCLUDE,
                    feature -> {

                        String code = String.valueOf(
                                feature.getAttribute("CNTR_ID")
                        );

                        if (!EUROPE_COUNTRY_CODES.contains(code)) {

                            return;
                        }

                        if (!(feature.getDefaultGeometry()
                                instanceof Geometry geometry)) {

                            return;
                        }

                        Geometry fixed =
                                GeometryFixer.fix(geometry);

                        if (fixed.isEmpty()) {

                            return;
                        }

                        if (!fixed.getEnvelopeInternal()
                                .intersects(
                                        EUROPE_EXTENT
                                                .getEnvelopeInternal()
                                )) {

                            return;
                        }

                        fixed = OverlayNGRobust.overlay(
                                fixed,
                                EUROPE_EXTENT,
                                OverlayNG.INTERSECTION
                        );

                        if (!fixed.isEmpty()
                                && fixed.getArea() > 0) {

                            fixed.setSRID(4326);

                            geometries.add(fixed);

                            log.debug(
                                    "Included country: {}",
                                    code
                            );
                        }
                    },
                    PROGRESS_KEY
            );

            if (geometries.isEmpty()) {

                throw new IOException(
                        "No European country geometries found."
                );
            }

            // Union is a separate stage with no known
            // measurable number of operations.

            progressService.start(
                    PROGRESS_KEY,
                    "Combining European country geometries",
                    -1,
                    "geometries"
            );

            Geometry boundary =
                    GeometryFixer.fix(
                            OverlayNGRobust.union(geometries)
                    );

            boundary.setSRID(4326);

            if (boundary.isEmpty()
                    || !boundary.isValid()
                    || boundary.getDimension() != 2) {

                throw new IllegalStateException(
                        "Invalid European boundary geometry."
                );
            }

            cachedBoundary = boundary;

            progressService.complete(
                    PROGRESS_KEY,
                    "European boundary prepared successfully"
            );

            log.info(
                    "European boundary prepared successfully. "
                            + "Included geometries: {}",
                    geometries.size()
            );

            return cachedBoundary.copy();

        } catch (IOException | RuntimeException e) {

            progressService.fail(
                    PROGRESS_KEY,
                    e.getMessage()
            );

            log.error(
                    "European boundary processing failed.",
                    e
            );

            throw e;
        }
    }

    public synchronized void invalidateCache() {

        cachedBoundary = null;

        progressService.clear(PROGRESS_KEY);

        log.debug(
                "European boundary cache cleared."
        );
    }

    public synchronized boolean isCached() {

        return cachedBoundary != null;
    }
}