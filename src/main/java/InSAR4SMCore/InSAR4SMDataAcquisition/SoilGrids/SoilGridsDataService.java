package InSAR4SMCore.InSAR4SMDataAcquisition.SoilGrids;

import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.AOIEntity;
import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.AOICoordinateService;
import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressService;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.geotools.gce.geotiff.GeoTiffReader;
import org.geotools.referencing.CRS;

import org.locationtech.jts.geom.Envelope;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.awt.image.Raster;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.URLEncoder;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;

import java.util.Locale;

@Slf4j
@Service
@RequiredArgsConstructor
public class SoilGridsDataService {

    private static final String BASE_URL =
            "https://maps.isric.org/mapserv";

    private static final String WGS84 =
            "http://www.opengis.net/def/crs/EPSG/0/4326";

    private final AOICoordinateService coordinateService;
    private final ProgressService progressService;

    @Value("${insar4sm.soilgrids.data-directory:data/soilgrids}")
    private String dataDirectory;

    @Value("${insar4sm.soilgrids.margin-degrees:0.02}")
    private double marginDegrees;

    private final HttpClient httpClient =
            HttpClient.newBuilder()
                    .followRedirects(HttpClient.Redirect.NORMAL)
                    .connectTimeout(Duration.ofSeconds(30))
                    .build();

    public enum DownloadResult {
        DOWNLOADED,
        SKIPPED
    }

    public synchronized DownloadResult acquireData(
            AOIEntity aoi
    ) throws IOException, InterruptedException {

        String progressKey =
                getProgressKey(aoi.getCode());

        progressService.start(
                progressKey,
                "Preparing SoilGrids download",
                2,
                "files"
        );

        try {

            Envelope bounds = getBounds(aoi);

            Path directory =
                    getAOIDirectory(aoi.getCode());

            Files.createDirectories(directory);

            Path sandFile = directory.resolve("sand.tif");
            Path clayFile = directory.resolve("clay.tif");

            boolean sandAvailable =
                    isValidGeoTiff(sandFile, bounds);

            boolean clayAvailable =
                    isValidGeoTiff(clayFile, bounds);

            if (sandAvailable && clayAvailable) {

                progressService.skip(
                        progressKey,
                        "Sand and clay already available"
                );

                log.info(
                        "SoilGrids already available for {}",
                        aoi.getCode()
                );

                return DownloadResult.SKIPPED;
            }

            progressService.update(
                    progressKey,
                    0,
                    "Checking sand"
            );

            if (!sandAvailable) {

                downloadProperty(
                        "sand",
                        bounds,
                        sandFile
                );
            }

            progressService.update(
                    progressKey,
                    1,
                    "Sand available. Checking clay."
            );

            if (!clayAvailable) {

                downloadProperty(
                        "clay",
                        bounds,
                        clayFile
                );
            }

            progressService.update(
                    progressKey,
                    2,
                    "Sand and clay available"
            );

            progressService.complete(
                    progressKey,
                    "SoilGrids acquisition completed"
            );

            log.info(
                    "SoilGrids acquisition completed for {}",
                    aoi.getCode()
            );

            return DownloadResult.DOWNLOADED;

        } catch (InterruptedException e) {

            Thread.currentThread().interrupt();

            progressService.fail(
                    progressKey,
                    "SoilGrids acquisition interrupted"
            );

            throw e;

        } catch (IOException | RuntimeException e) {

            progressService.fail(
                    progressKey,
                    e.getMessage()
            );

            log.error(
                    "SoilGrids acquisition failed for {}",
                    aoi.getCode(),
                    e
            );

            throw e;
        }
    }

    private void downloadProperty(
            String property,
            Envelope bounds,
            Path destination
    ) throws IOException, InterruptedException {

        String url = buildUrl(
                property,
                bounds
        );

        Path temporaryFile = Files.createTempFile(
                destination.getParent(),
                property + "-",
                ".tif"
        );

        try {

            log.info(
                    "Downloading SoilGrids {}: {}",
                    property,
                    destination
            );

            HttpRequest request =
                    HttpRequest.newBuilder()
                            .uri(URI.create(url))
                            .timeout(Duration.ofMinutes(2))
                            .GET()
                            .build();

            HttpResponse<Path> response =
                    httpClient.send(
                            request,
                            HttpResponse.BodyHandlers.ofFile(
                                    temporaryFile,
                                    StandardOpenOption.WRITE,
                                    StandardOpenOption.TRUNCATE_EXISTING
                            )
                    );

            if (response.statusCode() != 200) {

                throw new IOException(
                        "SoilGrids HTTP error: "
                                + response.statusCode()
                );
            }

            if (!isValidGeoTiff(
                    temporaryFile,
                    bounds
            )) {

                throw new IOException(
                        "Invalid SoilGrids GeoTIFF: "
                                + property
                );
            }

            moveFile(
                    temporaryFile,
                    destination
            );

            log.info(
                    "SoilGrids download completed: {}",
                    destination
            );

        } finally {

            Files.deleteIfExists(temporaryFile);
        }
    }

    private String buildUrl(
            String property,
            Envelope bounds
    ) {

        if (!"sand".equals(property)
                && !"clay".equals(property)) {

            throw new IllegalArgumentException(
                    "Unsupported SoilGrids property."
            );
        }

        String longitudeSubset =
                String.format(
                        Locale.ROOT,
                        "long(%.8f,%.8f)",
                        bounds.getMinX(),
                        bounds.getMaxX()
                );

        String latitudeSubset =
                String.format(
                        Locale.ROOT,
                        "lat(%.8f,%.8f)",
                        bounds.getMinY(),
                        bounds.getMaxY()
                );

        return BASE_URL
                + "?map=" + encode(
                "/map/" + property + ".map"
        )
                + "&SERVICE=WCS"
                + "&VERSION=2.0.1"
                + "&REQUEST=GetCoverage"
                + "&COVERAGEID="
                + property + "_0-5cm_mean"
                + "&FORMAT=GEOTIFF_INT16"
                + "&SUBSET=" + encode(longitudeSubset)
                + "&SUBSET=" + encode(latitudeSubset)
                + "&SUBSETTINGCRS=" + encode(WGS84)
                + "&OUTPUTCRS=" + encode(WGS84);
    }

    private Envelope getBounds(
            AOIEntity aoi
    ) throws IOException {

        if (aoi == null
                || aoi.getGeometry() == null
                || aoi.getGeometry().isEmpty()) {

            throw new IllegalArgumentException(
                    "Invalid AOI geometry."
            );
        }

        if (aoi.getGeometry().getSRID() != 3035) {

            throw new IllegalArgumentException(
                    "AOI geometry must use EPSG:3035."
            );
        }

        try {

            var geometry =
                    coordinateService.toWGS84(
                            aoi.getGeometry()
                    );

            Envelope bounds = new Envelope(
                    geometry.getEnvelopeInternal()
            );

            bounds.expandBy(marginDegrees);

            return bounds;

        } catch (Exception e) {

            throw new IOException(
                    "AOI coordinate transformation failed.",
                    e
            );
        }
    }

    public boolean isAvailable(
            AOIEntity aoi
    ) {

        try {

            Envelope bounds = getBounds(aoi);

            Path directory =
                    getAOIDirectory(aoi.getCode());

            return isValidGeoTiff(
                    directory.resolve("sand.tif"),
                    bounds
            )
                    && isValidGeoTiff(
                    directory.resolve("clay.tif"),
                    bounds
            );

        } catch (IOException | RuntimeException e) {

            return false;
        }
    }

    private boolean isValidGeoTiff(
            Path file,
            Envelope expectedBounds
    ) {

        GeoTiffReader reader = null;

        try {

            if (!Files.isRegularFile(file)
                    || Files.size(file) == 0) {

                return false;
            }

            reader = new GeoTiffReader(file.toFile());

            var coverage = reader.read(null);

            if (coverage == null) {

                return false;
            }

            try {

                var expectedCRS =
                        CRS.decode("EPSG:4326", true);

                if (!CRS.equalsIgnoreMetadata(
                        coverage.getCoordinateReferenceSystem2D(),
                        expectedCRS
                )) {

                    return false;
                }

                var envelope = coverage.getEnvelope2D();

                double tolerance = 0.003;

                if (envelope.getMinX()
                        > expectedBounds.getMinX() + tolerance
                        || envelope.getMaxX()
                        < expectedBounds.getMaxX() - tolerance
                        || envelope.getMinY()
                        > expectedBounds.getMinY() + tolerance
                        || envelope.getMaxY()
                        < expectedBounds.getMaxY() - tolerance) {

                    return false;
                }

                Raster raster =
                        coverage.getRenderedImage().getData();

                boolean containsValidValues = false;

                for (int y = raster.getMinY();
                     y < raster.getMinY() + raster.getHeight();
                     y++) {

                    for (int x = raster.getMinX();
                         x < raster.getMinX() + raster.getWidth();
                         x++) {

                        double value =
                                raster.getSampleDouble(x, y, 0);

                        if (Double.isFinite(value)
                                && value >= 0
                                && value <= 1000) {

                            containsValidValues = true;
                        }
                    }
                }

                return containsValidValues;

            } finally {

                coverage.dispose(true);
            }

        } catch (Exception e) {

            return false;

        } finally {

            if (reader != null) {

                reader.dispose();
            }
        }
    }

    public Path getAOIDirectory(
            String aoiCode
    ) {

        if (aoiCode == null
                || !aoiCode.matches(
                "AOI--?\\d+--?\\d+"
        )) {

            throw new IllegalArgumentException(
                    "Invalid AOI code."
            );
        }

        return Path.of(
                        dataDirectory,
                        aoiCode
                )
                .toAbsolutePath()
                .normalize();
    }

    public Path getSandPath(
            String aoiCode
    ) {

        return getAOIDirectory(aoiCode)
                .resolve("sand.tif");
    }

    public Path getClayPath(
            String aoiCode
    ) {

        return getAOIDirectory(aoiCode)
                .resolve("clay.tif");
    }

    public String getProgressKey(
            String aoiCode
    ) {

        return "soilgrids:" + aoiCode;
    }

    private String encode(String value) {

        return URLEncoder.encode(
                value,
                StandardCharsets.UTF_8
        );
    }

    private void moveFile(
            Path source,
            Path destination
    ) throws IOException {

        try {

            Files.move(
                    source,
                    destination,
                    StandardCopyOption.REPLACE_EXISTING,
                    StandardCopyOption.ATOMIC_MOVE
            );

        } catch (AtomicMoveNotSupportedException e) {

            Files.move(
                    source,
                    destination,
                    StandardCopyOption.REPLACE_EXISTING
            );
        }
    }
}