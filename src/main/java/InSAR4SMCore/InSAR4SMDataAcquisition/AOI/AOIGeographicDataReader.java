package InSAR4SMCore.InSAR4SMDataAcquisition.AOI;

import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressService;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.geotools.api.feature.simple.SimpleFeature;
import org.geotools.api.filter.Filter;
import org.geotools.data.shapefile.ShapefileDataStore;

import org.springframework.stereotype.Service;

import java.io.IOException;

import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;

import java.util.Locale;
import java.util.function.Consumer;

@Slf4j
@Service
@RequiredArgsConstructor
public class AOIGeographicDataReader {

    private final ProgressService progressService;

    public void readFeatures(
            Path directory,
            Filter filter,
            Consumer<SimpleFeature> consumer
    ) throws IOException {

        readFeatures(
                directory,
                filter,
                consumer,
                getProgressKey(directory),
                null
        );
    }

    public void readFeatures(
            Path directory,
            Filter filter,
            Consumer<SimpleFeature> consumer,
            String progressKey
    ) throws IOException {

        readFeatures(
                directory,
                filter,
                consumer,
                progressKey,
                null
        );
    }

    public void readFeatures(
            Path directory,
            Filter filter,
            Consumer<SimpleFeature> consumer,
            String progressKey,
            Charset charset
    ) throws IOException {

        progressService.start(
                progressKey,
                "Opening shapefile",
                -1,
                "features"
        );

        ShapefileDataStore dataStore = null;

        try {

            Path shapefile = findShapefile(directory);

            log.info(
                    "Reading shapefile: {}",
                    shapefile
            );

            dataStore = new ShapefileDataStore(
                    shapefile.toUri().toURL()
            );

            /*
             * Apply an explicit DBF charset when requested.
             *
             * Existing callers retain the original behavior.
             * Administrative GISCO datasets can explicitly
             * request UTF-8.
             */
            if (charset != null) {

                dataStore.setTryCPGFile(false);
                dataStore.setCharset(charset);

                log.info(
                        "Using explicit shapefile charset: {}",
                        charset.name()
                );
            }

            var featureSource =
                    dataStore.getFeatureSource();

            var collection =
                    featureSource.getFeatures(filter);

            long totalFeatures =
                    collection.size();

            log.info(
                    "Total shapefile features: {}",
                    totalFeatures
            );

            progressService.start(
                    progressKey,
                    "Processing geographic features",
                    totalFeatures,
                    "features"
            );

            long processedFeatures = 0;

            try (var iterator = collection.features()) {

                while (iterator.hasNext()) {

                    if (Thread.currentThread()
                            .isInterrupted()) {

                        throw new IOException(
                                "Shapefile processing interrupted."
                        );
                    }

                    SimpleFeature feature =
                            iterator.next();

                    consumer.accept(feature);

                    processedFeatures++;

                    progressService.update(
                            progressKey,
                            processedFeatures,
                            "Processing feature "
                                    + processedFeatures
                                    + (totalFeatures >= 0
                                    ? " / " + totalFeatures
                                    : "")
                    );

                    if (processedFeatures % 10000 == 0) {

                        log.info(
                                "Processed geographic features: {} / {}",
                                processedFeatures,
                                totalFeatures
                        );
                    }
                }
            }

            progressService.complete(
                    progressKey,
                    "Geographic features processed successfully"
            );

            log.info(
                    "Shapefile processing completed. Total processed: {}",
                    processedFeatures
            );

        } catch (IOException | RuntimeException e) {

            progressService.fail(
                    progressKey,
                    e.getMessage()
            );

            log.error(
                    "Shapefile processing failed: {}",
                    directory,
                    e
            );

            throw e;

        } finally {

            if (dataStore != null) {

                dataStore.dispose();
            }
        }
    }

    private Path findShapefile(
            Path directory
    ) throws IOException {

        try (var files = Files.walk(directory)) {

            var shapefiles = files
                    .filter(Files::isRegularFile)
                    .filter(path -> path.toString()
                            .toLowerCase(Locale.ROOT)
                            .endsWith(".shp"))
                    .toList();

            if (shapefiles.size() != 1) {

                throw new IOException(
                        "Expected exactly one shapefile in: "
                                + directory
                );
            }

            return shapefiles.getFirst();
        }
    }

    public String getProgressKey(
            Path directory
    ) {

        return "geographic-reading:"
                + directory
                .toAbsolutePath()
                .normalize();
    }
}