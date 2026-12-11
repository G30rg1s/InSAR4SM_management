package InSAR4SMCore.InSAR4SMDataAcquisition.AOI;

import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressService;
import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressSnapshot;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.locationtech.jts.geom.*;
import org.locationtech.jts.index.strtree.STRtree;
import org.locationtech.jts.operation.overlayng.OverlayNG;
import org.locationtech.jts.operation.overlayng.OverlayNGRobust;

import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

@Slf4j
@Service
@RequiredArgsConstructor
public class AOIGridGenerator {

    public static final String PROGRESS_KEY =
            "european-grid-generation";

    private final AOIConfiguration configuration;
    private final ProgressService progressService;

    public void generateGrid(
            List<Geometry> landGeometries,
            Consumer<AOIEntity> consumer
    ) {

        progressService.start(
                PROGRESS_KEY,
                "Preparing European grid",
                -1,
                "cells"
        );

        try {

            if (landGeometries.isEmpty()) {

                throw new IllegalArgumentException(
                        "No land geometries available."
                );
            }

            int gridSize = configuration.getGridSize();

            if (gridSize <= 0) {

                throw new IllegalArgumentException(
                        "Grid size must be positive."
                );
            }

            double originX =
                    configuration.getGridOriginX();

            double originY =
                    configuration.getGridOriginY();

            GeometryFactory geometryFactory =
                    new GeometryFactory(
                            new PrecisionModel(),
                            configuration.getSrid()
                    );

            STRtree spatialIndex = new STRtree();

            Envelope bounds = new Envelope();

            log.info("Building land geometry spatial index.");

            for (Geometry geometry : landGeometries) {

                if (geometry.getSRID()
                        != configuration.getSrid()) {

                    throw new IllegalArgumentException(
                            "Invalid geometry SRID."
                    );
                }

                Envelope envelope =
                        geometry.getEnvelopeInternal();

                spatialIndex.insert(
                        envelope,
                        geometry
                );

                bounds.expandToInclude(envelope);
            }

            spatialIndex.build();

            int minColumn = (int) Math.floor(
                    (bounds.getMinX() - originX) / gridSize
            );

            int maxColumn = (int) Math.ceil(
                    (bounds.getMaxX() - originX) / gridSize
            );

            int minRow = (int) Math.floor(
                    (bounds.getMinY() - originY) / gridSize
            );

            int maxRow = (int) Math.ceil(
                    (bounds.getMaxY() - originY) / gridSize
            );

            long totalRows =
                    (long) maxRow - minRow;

            long totalColumns =
                    (long) maxColumn - minColumn;

            long totalCells = Math.multiplyExact(
                    totalRows,
                    totalColumns
            );

            if (totalCells <= 0) {

                throw new IllegalStateException(
                        "No candidate grid cells available."
                );
            }

            long processedCount = 0;
            long generatedCount = 0;
            long rejectedCount = 0;

            progressService.start(
                    PROGRESS_KEY,
                    "Generating European AOI grid",
                    totalCells,
                    "cells"
            );

            log.info(
                    "Starting European grid generation. "
                            + "Grid size: {} m. "
                            + "Rows: {}. Columns: {}. "
                            + "Total candidate cells: {}.",
                    gridSize,
                    totalRows,
                    totalColumns,
                    totalCells
            );

            long lastProgressUpdate =
                    System.nanoTime();

            for (int row = minRow;
                 row < maxRow;
                 row++) {

                for (int column = minColumn;
                     column < maxColumn;
                     column++) {

                    if (Thread.currentThread()
                            .isInterrupted()) {

                        throw new IllegalStateException(
                                "Grid generation interrupted."
                        );
                    }

                    double x =
                            originX + (double) column * gridSize;

                    double y =
                            originY + (double) row * gridSize;

                    Envelope cellEnvelope =
                            new Envelope(
                                    x,
                                    x + gridSize,
                                    y,
                                    y + gridSize
                            );

                    Polygon cell =
                            (Polygon) geometryFactory
                                    .toGeometry(cellEnvelope);

                    double landPercentage =
                            calculateLandPercentage(
                                    cell,
                                    spatialIndex
                            );

                    if (landPercentage > 0) {

                        AOIEntity aoi = new AOIEntity();

                        aoi.setCode(
                                "AOI-" + row + "-" + column
                        );

                        aoi.setGeometry(cell);

                        aoi.setGridRow(row);

                        aoi.setGridColumn(column);

                        aoi.setLandPercentage(
                                landPercentage
                        );

                        consumer.accept(aoi);

                        generatedCount++;

                    } else {

                        rejectedCount++;
                    }

                    processedCount++;

                    long now = System.nanoTime();

                    if (now - lastProgressUpdate
                            >= 500_000_000L
                            || processedCount == totalCells) {

                        progressService.update(
                                PROGRESS_KEY,
                                processedCount,
                                buildProgressMessage(
                                        processedCount,
                                        totalCells,
                                        generatedCount,
                                        rejectedCount
                                )
                        );

                        lastProgressUpdate = now;
                    }

                    if (processedCount % 10000 == 0) {

                        double percentage =
                                processedCount * 100.0
                                        / totalCells;

                        log.info(
                                "Grid progress: {} / {} cells ({}%). "
                                        + "Generated AOIs: {}. "
                                        + "Rejected cells: {}.",
                                processedCount,
                                totalCells,
                                String.format(
                                        java.util.Locale.ROOT,
                                        "%.2f",
                                        percentage
                                ),
                                generatedCount,
                                rejectedCount
                        );
                    }
                }
            }

            String message =
                    buildProgressMessage(
                            processedCount,
                            totalCells,
                            generatedCount,
                            rejectedCount
                    );

            progressService.update(
                    PROGRESS_KEY,
                    processedCount,
                    message
            );

            progressService.complete(
                    PROGRESS_KEY,
                    message
            );

            log.info(
                    "European grid generation completed. "
                            + "Processed cells: {}. "
                            + "Generated AOIs: {}. "
                            + "Rejected cells: {}.",
                    processedCount,
                    generatedCount,
                    rejectedCount
            );

        } catch (RuntimeException e) {

            progressService.fail(
                    PROGRESS_KEY,
                    e.getMessage()
            );

            log.error(
                    "European grid generation failed.",
                    e
            );

            throw e;
        }
    }

    private double calculateLandPercentage(
            Polygon cell,
            STRtree spatialIndex
    ) {

        List<Geometry> intersections =
                new ArrayList<>();

        for (Object candidate : spatialIndex.query(
                cell.getEnvelopeInternal()
        )) {

            Geometry landGeometry =
                    (Geometry) candidate;

            Geometry intersection =
                    OverlayNGRobust.overlay(
                            cell,
                            landGeometry,
                            OverlayNG.INTERSECTION
                    );

            if (!intersection.isEmpty()
                    && intersection.getArea() > 0) {

                intersections.add(intersection);
            }
        }

        if (intersections.isEmpty()) {

            return 0.0;
        }

        Geometry land =
                OverlayNGRobust.union(intersections);

        return Math.min(
                100.0,
                land.getArea()
                        / cell.getArea()
                        * 100.0
        );
    }

    private String buildProgressMessage(
            long processed,
            long total,
            long generated,
            long rejected
    ) {

        return "Processed: " + processed
                + " / " + total
                + " | Generated AOIs: " + generated
                + " | Rejected cells: " + rejected;
    }

    public ProgressSnapshot getProgress() {

        return progressService.get(PROGRESS_KEY);
    }
}