package InSAR4SMCore.InSAR4SMDataAcquisition.AOI;

import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressService;
import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressSnapshot;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.geotools.api.filter.Filter;
import org.geotools.api.referencing.operation.TransformException;

import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.util.GeometryFixer;
import org.locationtech.jts.operation.overlayng.OverlayNG;
import org.locationtech.jts.operation.overlayng.OverlayNGRobust;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class AOILandGeometryService {

    public static final String PROGRESS_KEY =
            "european-land-processing";

    private final OSMLandDataService osmLandDataService;
    private final AOIGeographicDataReader geographicDataReader;
    private final AOICoordinateService coordinateService;
    private final ProgressService progressService;

    public List<Geometry> loadLandGeometries(
            Geometry europeBoundary
    ) throws IOException, InterruptedException {

        progressService.start(
                PROGRESS_KEY,
                "Preparing European land geometries",
                -1,
                "features"
        );

        try {

            if (europeBoundary == null
                    || europeBoundary.isEmpty()
                    || !europeBoundary.isValid()
                    || europeBoundary.getDimension() != 2
                    || europeBoundary.getSRID() != 4326) {

                throw new IllegalArgumentException(
                        "A valid European boundary in EPSG:4326 is required."
                );
            }

            if (!osmLandDataService.isAvailable()) {

                throw new IllegalStateException(
                        "OSM land polygons are not available. "
                                + "Download OSM land polygons first."
                );
            }

            var directory =
                    osmLandDataService.getExtractedDirectory();

            var boundaryEnvelope =
                    europeBoundary.getEnvelopeInternal();

            List<Geometry> landGeometries =
                    new ArrayList<>();

            log.info(
                    "Starting European land geometry processing."
            );

            geographicDataReader.readFeatures(
                    directory,
                    Filter.INCLUDE,
                    feature -> {

                        if (!(feature.getDefaultGeometry()
                                instanceof Geometry geometry)) {

                            return;
                        }

                        if (geometry.isEmpty()) {

                            return;
                        }

                        if (!geometry.getEnvelopeInternal()
                                .intersects(boundaryEnvelope)) {

                            return;
                        }

                        Geometry clipped =
                                OverlayNGRobust.overlay(
                                        GeometryFixer.fix(geometry),
                                        europeBoundary,
                                        OverlayNG.INTERSECTION
                                );

                        if (clipped.isEmpty()
                                || clipped.getArea() <= 0) {

                            return;
                        }

                        clipped.setSRID(4326);

                        try {

                            Geometry projected =
                                    GeometryFixer.fix(
                                            coordinateService
                                                    .toEuropeanCRS(clipped)
                                    );

                            projected.setSRID(3035);

                            if (!projected.isEmpty()
                                    && projected.getArea() > 0) {

                                landGeometries.add(projected);

                                if (landGeometries.size() % 1000 == 0) {

                                    log.info(
                                            "Accepted European land geometries: {}",
                                            landGeometries.size()
                                    );
                                }
                            }

                        } catch (TransformException e) {

                            throw new IllegalStateException(
                                    "Land geometry transformation failed.",
                                    e
                            );
                        }
                    },
                    PROGRESS_KEY
            );

            if (landGeometries.isEmpty()) {

                throw new IllegalStateException(
                        "No European land geometries found."
                );
            }

            String message =
                    "Loaded "
                            + landGeometries.size()
                            + " European land geometries.";

            progressService.complete(
                    PROGRESS_KEY,
                    message
            );

            log.info(message);

            return landGeometries;

        } catch (IOException | RuntimeException e) {

            progressService.fail(
                    PROGRESS_KEY,
                    e.getMessage()
            );

            log.error(
                    "European land geometry processing failed.",
                    e
            );

            throw e;
        }
    }

    public ProgressSnapshot getProgress() {

        return progressService.get(PROGRESS_KEY);
    }
}