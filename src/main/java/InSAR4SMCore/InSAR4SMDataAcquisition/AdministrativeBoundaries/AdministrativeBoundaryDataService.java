package InSAR4SMCore.InSAR4SMDataAcquisition.AdministrativeBoundaries;

import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressService;
import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressSnapshot;

import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.GeographicFileService;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.stereotype.Service;

import java.io.IOException;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import java.util.List;
import java.util.Map;
import java.util.LinkedHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Service
@RequiredArgsConstructor
public class AdministrativeBoundaryDataService {

    public static final String PROGRESS_KEY =
            "administrative-boundaries-download";

    private static final String GISCO_BASE_URL =
            "https://gisco-services.ec.europa.eu/distribution/v2/";

    private final AdministrativeBoundaryConfiguration configuration;

    private final GeographicFileService geographicFileService;

    private final ProgressService progressService;

    private final AtomicBoolean running =
            new AtomicBoolean(false);

    // --------------------------------------------------
    // Supported datasets
    // --------------------------------------------------

    public enum Dataset {

        NUTS(
                "nuts",
                "NUTS_RG_01M_2024_4326"
        ),

        // Legacy dataset retained for cache inspection only; not acquired by acquireData().
        LAU(
                "lau",
                "LAU_RG_01M_2024_4326"
        ),

        ELSTAT_REGIONAL_UNITS(
                "elstat-regional-units-2021",
                "RegionalUnits2021"
        );

        private final String directory;

        private final String filename;

        Dataset(
                String directory,
                String filename
        ) {

            this.directory = directory;

            this.filename = filename;
        }

        public String getDirectory() {

            return directory;
        }

        public String getFilename() {

            return filename;
        }

        public String getArchiveFilename() {
            return this == ELSTAT_REGIONAL_UNITS
                    ? "PERIF_ENOT_2021.zip" : filename + ".shp.zip";
        }

        public Charset getZipCharset() {
            return this == ELSTAT_REGIONAL_UNITS
                    ? Charset.forName("IBM737") : StandardCharsets.UTF_8;
        }

        public String getDownloadUrl() {

            if (this == ELSTAT_REGIONAL_UNITS) {
                return "https://www.statistics.gr/documents/20181/1194366/PERIF_ENOT_2021.zip/8fd47af0-7ae6-c186-1a51-5c51404764bc";
            }

            return GISCO_BASE_URL
                    + directory
                    + "/shp/"
                    + filename
                    + ".shp.zip";
        }
    }

    // --------------------------------------------------
    // Acquire GISCO administrative datasets
    // --------------------------------------------------

    public void acquireData()
            throws IOException, InterruptedException {

        if (!running.compareAndSet(false, true)) {

            throw new IllegalStateException(
                    "Administrative boundary acquisition "
                            + "is already running."
            );
        }

        try {

            validateConfiguration();

            for (Dataset dataset : Dataset.values()) {
                progressService.clear(getDownloadProgressKey(dataset));
                progressService.clear(getExtractionProgressKey(dataset));
            }

            List<Dataset> datasets = List.of(
                    Dataset.NUTS,
                    Dataset.ELSTAT_REGIONAL_UNITS
            );

            progressService.start(
                    PROGRESS_KEY,
                    "Preparing GISCO and ELSTAT regional boundaries",
                    datasets.size(),
                    "datasets"
            );

            long processed = 0;

            for (Dataset dataset : datasets) {

                checkInterrupted();

                progressService.update(
                        PROGRESS_KEY,
                        processed,
                        "Preparing " + dataset.name()
                );

                acquireWithRetry(dataset);

                processed++;

                progressService.update(
                        PROGRESS_KEY,
                        processed,
                        dataset.name()
                                + " available. Processed: "
                                + processed
                                + " / "
                                + datasets.size()
                );
            }

            progressService.complete(
                    PROGRESS_KEY,
                    "GISCO NUTS and ELSTAT regional units available."
            );

            log.info(
                    "GISCO and ELSTAT regional datasets "
                            + "acquired successfully."
            );

        } catch (InterruptedException e) {

            Thread.currentThread().interrupt();

            progressService.fail(
                    PROGRESS_KEY,
                    "Administrative boundary acquisition interrupted."
            );

            throw e;

        } catch (IOException | RuntimeException e) {

            progressService.fail(
                    PROGRESS_KEY,
                    e.getMessage()
            );

            log.error(
                    "Administrative boundary acquisition failed.",
                    e
            );

            throw e;

        } finally {

            running.set(false);
        }
    }

    // --------------------------------------------------
    // Download and extract one dataset
    // --------------------------------------------------

    private void acquireDataset(
            Dataset dataset
    ) throws IOException, InterruptedException {

        Path archive =
                getArchivePath(dataset);

        Path extracted =
                getDatasetDirectory(dataset);

        Files.createDirectories(
                archive.getParent()
        );

        Files.createDirectories(extracted);

        log.info(
                "Preparing administrative dataset: {}",
                dataset.name()
        );

        geographicFileService.download(
                dataset.getDownloadUrl(),
                archive,
                dataset.getZipCharset()
        );

        checkInterrupted();

        geographicFileService.extractZip(
                archive,
                extracted,
                dataset.getZipCharset()
        );

        checkInterrupted();

        if (!isAvailable(dataset)) {

            throw new IOException(
                    "Administrative dataset is incomplete: "
                            + dataset.name()
            );
        }

        log.info(
                "Administrative dataset available: {}",
                dataset.name()
        );
    }

    // --------------------------------------------------
    // Retry mechanism
    // --------------------------------------------------

    private void acquireWithRetry(
            Dataset dataset
    ) throws IOException, InterruptedException {

        int maxAttempts =
                configuration.getMaxAttempts();

        for (int attempt = 1;
             attempt <= maxAttempts;
             attempt++) {

            checkInterrupted();

            try {

                acquireDataset(dataset);

                return;

            } catch (IOException e) {

                if (attempt == maxAttempts) {

                    throw e;
                }

                long delay =
                        configuration.getRetryDelayMs()
                                * attempt;

                log.warn(
                        "Administrative dataset {} failed. "
                                + "Retry: {} / {}. "
                                + "Delay: {} ms.",
                        dataset.name(),
                        attempt + 1,
                        maxAttempts,
                        delay
                );

                if (delay > 0) {

                    Thread.sleep(delay);
                }
            }
        }

        throw new IOException(
                "Administrative dataset acquisition exhausted: "
                        + dataset.name()
        );
    }

    // --------------------------------------------------
    // Archive path
    // --------------------------------------------------

    public Path getArchivePath(
            Dataset dataset
    ) {

        return configuration
                .getDownloadDirectory()
                .resolve(
                        dataset.getArchiveFilename()
                );
    }

    // --------------------------------------------------
    // Extracted dataset directory
    // --------------------------------------------------

    public Path getDatasetDirectory(
            Dataset dataset
    ) {

        return configuration
                .getExtractedDirectory()
                .resolve(
                        dataset.getDirectory()
                );
    }

    // --------------------------------------------------
    // Locate shapefile
    // --------------------------------------------------

    public Path getShapefile(
            Dataset dataset
    ) throws IOException {

        Path directory =
                getDatasetDirectory(dataset);

        if (!Files.isDirectory(directory)) {

            throw new IOException(
                    "Dataset directory does not exist: "
                            + directory
            );
        }

        String expectedFilename =
                dataset.getFilename()
                        + ".shp";

        try (var files = Files.walk(directory)) {

            List<Path> matches = files

                    .filter(Files::isRegularFile)

                    .filter(path ->
                            path.getFileName()
                                    .toString()
                                    .equalsIgnoreCase(
                                            expectedFilename
                                    )
                    )

                    .toList();

            if (matches.size() != 1) {

                throw new IOException(
                        "Expected exactly one shapefile: "
                                + expectedFilename
                );
            }

            return matches.getFirst();
        }
    }

    // --------------------------------------------------
    // Dataset availability
    // --------------------------------------------------

    public boolean isAvailable(
            Dataset dataset
    ) {

        try {

            Path archive =
                    getArchivePath(dataset);

            if (!Files.isRegularFile(archive)
                    || Files.size(archive) <= 0) {

                return false;
            }

            Path extracted =
                    getDatasetDirectory(dataset);

            Path marker =
                    extracted.resolve(
                            ".extraction-complete"
                    );

            if (!Files.isRegularFile(marker)) {

                return false;
            }

            Path shapefile =
                    getShapefile(dataset);

            Path directory =
                    shapefile.getParent();

            String basename =
                    dataset.getFilename();

            for (String extension : List.of(
                    ".shp",
                    ".shx",
                    ".dbf",
                    ".prj"
            )) {

                Path requiredFile =
                        directory.resolve(
                                basename + extension
                        );

                if (!Files.isRegularFile(requiredFile)
                        || Files.size(requiredFile) <= 0) {

                    return false;
                }
            }

            return true;

        } catch (IOException e) {

            return false;
        }
    }

    // --------------------------------------------------
    // Combined GISCO dataset availability
    // --------------------------------------------------

    public boolean isAvailable() {

        return isAvailable(Dataset.NUTS)
                && isAvailable(Dataset.ELSTAT_REGIONAL_UNITS);
    }

    public boolean isElstatRegionalUnitsAvailable() {
        return isAvailable(Dataset.ELSTAT_REGIONAL_UNITS);
    }

    public boolean isNutsAvailable() {

        return isAvailable(Dataset.NUTS);
    }

    public boolean isLauAvailable() {

        return isAvailable(Dataset.LAU);
    }

    public boolean isRunning() {

        return running.get();
    }

    // --------------------------------------------------
    // Progress keys
    // --------------------------------------------------

    public String getDownloadProgressKey(
            Dataset dataset
    ) {

        return geographicFileService.downloadKey(
                getArchivePath(dataset)
        );
    }

    public String getExtractionProgressKey(
            Dataset dataset
    ) {

        return geographicFileService.extractionKey(
                getDatasetDirectory(dataset)
        );
    }

    // --------------------------------------------------
    // Progress snapshots
    // --------------------------------------------------

    public ProgressSnapshot getProgress() {

        return progressService.get(
                PROGRESS_KEY
        );
    }

    public ProgressSnapshot getDownloadProgress(
            Dataset dataset
    ) {

        return labelProgress(dataset, progressService.get(
                getDownloadProgressKey(dataset)
        ));
    }

    public ProgressSnapshot getExtractionProgress(
            Dataset dataset
    ) {

        return labelProgress(dataset, progressService.get(
                getExtractionProgressKey(dataset)
        ));
    }

    private ProgressSnapshot labelProgress(Dataset dataset, ProgressSnapshot snapshot) {
        if (snapshot == null) return null;
        return new ProgressSnapshot(snapshot.key(), (dataset == Dataset.ELSTAT_REGIONAL_UNITS ? "ELSTAT" : dataset.name()) + " - " + snapshot.stage(),
                snapshot.status(), snapshot.processed(), snapshot.total(), snapshot.unit(),
                snapshot.percentage(), snapshot.unitsPerSecond(), snapshot.elapsedSeconds(),
                snapshot.estimatedRemainingSeconds(), snapshot.message());
    }

    public Map<String, Object> getDetailedProgress() {

        Map<String, Object> result =
                new LinkedHashMap<>();

        result.put(
                "administrativeDownload",
                getProgress()
        );

        result.put(
                "nutsDownload",
                getDownloadProgress(Dataset.NUTS)
        );

        result.put(
                "nutsExtraction",
                getExtractionProgress(Dataset.NUTS)
        );

        result.put("elstatDownload", getDownloadProgress(Dataset.ELSTAT_REGIONAL_UNITS));
        result.put("elstatExtraction", getExtractionProgress(Dataset.ELSTAT_REGIONAL_UNITS));

        return result;
    }

    // --------------------------------------------------
    // Configuration validation
    // --------------------------------------------------

    private void validateConfiguration() {

        if (configuration.getMaxAttempts() < 1

                || configuration.getRetryDelayMs() < 0

                || configuration.getBatchSize() < 1) {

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
                    "Administrative boundary acquisition interrupted."
            );
        }
    }
}
