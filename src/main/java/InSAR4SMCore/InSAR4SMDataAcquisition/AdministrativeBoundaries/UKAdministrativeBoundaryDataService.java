package InSAR4SMCore.InSAR4SMDataAcquisition.AdministrativeBoundaries;

import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.GeographicFileService;
import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressService;
import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressSnapshot;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.nio.file.StandardCopyOption;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Acquisition of the ONS December 2024 regional boundary datasets.
 * Only countries and counties/unitary authorities are acquired automatically.
 * Legacy LAD and lookup APIs are retained temporarily for source compatibility;
 * the regional importer must not call them.
 * Does not import database rows or start automatically.
 * The importing service must read the declared CRS, resolve official
 * parent codes and remove duplicate administrative levels before publication.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class UKAdministrativeBoundaryDataService {

    public static final String COUNTRY_CODE = "UK";
    public static final String SOURCE = "ONS_2024";
    public static final String PROGRESS_KEY = "administrative-uk-acquisition";

    private static final String DOWNLOAD_BASE =
            "https://open-geography-portalx-ons.hub.arcgis.com/api/download/v1/items/";

    private final AdministrativeBoundaryConfiguration configuration;
    private final GeographicFileService geographicFileService;
    private final ProgressService progressService;
    private final AtomicBoolean running = new AtomicBoolean(false);

    private static final int MAX_LOOKUP_BYTES = 2 * 1024 * 1024;
    private final HttpClient lookupClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(30))
            .followRedirects(HttpClient.Redirect.NORMAL).build();

    public enum Lookup {
        COUNTRY("lad-country-2024.csv", "CTRY24CD", false, "ukCountryLookup",
                "c7a307e84dae47f18a1bd756d18918af"),
        COUNTY("lad-county-2024.csv", "CTY24CD", true, "ukCountyLookup",
                "7b21cc353fe940e9b0e05442830939ab");

        private final String filename, parentField, progressKey, itemId;
        private final boolean allowBlank;
        Lookup(String filename, String parentField, boolean allowBlank,
               String progressKey, String itemId) {
            this.filename = filename;
            this.parentField = parentField;
            this.allowBlank = allowBlank;
            this.progressKey = progressKey;
            this.itemId = itemId;
        }
        public String getDownloadUrl() {
            return DOWNLOAD_BASE + itemId + "/csv?layers=0";
        }
    }

    public enum Dataset {
        COUNTRIES(
                "countries", "UK countries", "ukCountries",
                "6f18dfc308d04372929dea6afa44b2c7",
                "https://www.data.gov.uk/dataset/d03eb8db-ebbe-4976-b9ca-32274b2b1078/countries-december-2024-boundaries-uk-bsc"
        ),
        COUNTIES_AND_UNITARY_AUTHORITIES(
                "counties-and-unitary-authorities", "UK counties and unitary authorities", "ukCounties",
                "a87d29b4cb264226a7cf8ba03a7e0790",
                "https://www.data.gov.uk/dataset/2a0917fd-308d-486d-8a1b-4115869295b2/counties-and-unitary-authorities-december-2024-boundaries-uk-bsc"
        ),
        LOCAL_AUTHORITY_DISTRICTS(
                "local-authority-districts", "UK local authority districts", "ukLocalAuthorities",
                "10472cc10426451b882d1be3d239a202",
                "https://www.data.gov.uk/dataset/817e5a81-b1ed-4b69-b223-0b93de514e8b/local-authority-districts-december-2024-boundaries-uk-bsc3"
        );

        private final String directory;
        private final String title;
        private final String progressPrefix;
        private final String itemId;
        private final String catalogueUrl;

        Dataset(String directory, String title, String progressPrefix,
                String itemId, String catalogueUrl) {
            this.directory = directory;
            this.title = title;
            this.progressPrefix = progressPrefix;
            this.itemId = itemId;
            this.catalogueUrl = catalogueUrl;
        }

        public String getDirectory() { return directory; }
        public String getTitle() { return title; }
        public String getProgressPrefix() { return progressPrefix; }
        public String getCatalogueUrl() { return catalogueUrl; }
        public String getDownloadUrl() {
            return DOWNLOAD_BASE + itemId + "/shapefile?layers=0";
        }
    }

    private static final List<Dataset> REGIONAL_DATASETS = List.of(
            Dataset.COUNTRIES, Dataset.COUNTIES_AND_UNITARY_AUTHORITIES);

    public void acquireData() throws IOException, InterruptedException {
        if (!running.compareAndSet(false, true)) {
            throw new IllegalStateException("UK administrative acquisition is already running.");
        }
        try {
            progressService.start(PROGRESS_KEY, "Preparing UK regional datasets",
                    REGIONAL_DATASETS.size(), "datasets");
            if (configuration.getMaxAttempts() < 1 || configuration.getRetryDelayMs() < 0) {
                throw new IllegalStateException("Invalid administrative acquisition retry configuration.");
            }
            for (Dataset dataset : Dataset.values()) {
                progressService.clear(getDownloadProgressKey(dataset));
                progressService.clear(getExtractionProgressKey(dataset));
            }
            for (Lookup lookup : Lookup.values()) progressService.clear(lookup.progressKey);
            long processed = 0;
            for (Dataset dataset : REGIONAL_DATASETS) {
                checkInterrupted();
                progressService.update(PROGRESS_KEY, processed, "Preparing " + dataset.getTitle());
                acquireWithRetry(dataset);
                progressService.update(PROGRESS_KEY, ++processed, dataset.getTitle() + " available.");
            }
            if (!isAvailable()) throw new IOException("Incomplete ONS regional datasets.");
            progressService.complete(PROGRESS_KEY, "ONS regional geometry datasets available; hierarchy not imported.");
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            progressService.fail(PROGRESS_KEY, "UK administrative acquisition interrupted.");
            throw ex;
        } catch (IOException | RuntimeException ex) {
            progressService.fail(PROGRESS_KEY, Objects.toString(ex.getMessage(), "UK acquisition failed."));
            throw ex;
        } finally {
            running.set(false);
        }
    }

    private void acquireWithRetry(Dataset dataset) throws IOException, InterruptedException {
        int attempts = configuration.getMaxAttempts();
        for (int attempt = 1; attempt <= attempts; attempt++) {
            checkInterrupted();
            try {
                Path archive = getArchivePath(dataset);
                Path directory = getDatasetDirectory(dataset);
                // The shared service validates ZIPs, reuses good files and uses
                // a temporary file before publishing a completed download.
                geographicFileService.download(dataset.getDownloadUrl(), archive);
                checkInterrupted();
                geographicFileService.extractZip(archive, directory);
                checkInterrupted();
                validateDataset(dataset);
                log.info("ONS dataset available: {}", dataset.getTitle());
                return;
            } catch (IOException ex) {
                if (attempt == attempts) {
                    throw new IOException("ONS dataset unavailable or invalid: " + dataset.getTitle()
                            + ". Catalogue: " + dataset.getCatalogueUrl(), ex);
                }
                log.warn("ONS dataset {} failed (attempt {}/{}): {}", dataset.getTitle(),
                        attempt, attempts, ex.getMessage());
                Thread.sleep(configuration.getRetryDelayMs());
            }
        }
    }

    public Path getLookupPath(Lookup lookup) {
        return configuration.getDownloadDirectory().resolve("ons-2024")
                .resolve("lookups").resolve(lookup.filename);
    }

    public Path getCountryLookup() { return getLookupPath(Lookup.COUNTRY); }
    public Path getCountyLookup() { return getLookupPath(Lookup.COUNTY); }

    private void validateLookup(Lookup lookup, Path file) throws IOException {
        if (!Files.isRegularFile(file) || Files.size(file) == 0
                || Files.size(file) > MAX_LOOKUP_BYTES) {
            throw new IOException("Missing or invalid ONS lookup: " + file);
        }
        Map<String, String> mappings = UKAdministrativeBoundaryService.readLookup(
                file, lookup.parentField, lookup.allowBlank);
        if (lookup == Lookup.COUNTRY && (mappings.size() != 361
                || !new java.util.HashSet<>(mappings.values()).equals(
                java.util.Set.of("E92000001", "S92000003", "W92000004", "N92000002")))) {
            throw new IOException("Unexpected ONS country lookup coverage: " + mappings.size());
        }
        if (lookup == Lookup.COUNTY && mappings.entrySet().stream().anyMatch(
                e -> !e.getKey().startsWith("E") || !e.getValue().startsWith("E"))) {
            throw new IOException("Unexpected non-English code in ONS county lookup.");
        }
    }

    public boolean isLookupAvailable(Lookup lookup) {
        try {
            validateLookup(lookup, getLookupPath(lookup));
            return true;
        } catch (IOException ex) {
            return false;
        }
    }

    private void acquireLookupWithRetry(Lookup lookup) throws IOException, InterruptedException {
        int attempts = configuration.getMaxAttempts();
        for (int attempt = 1; attempt <= attempts; attempt++) {
            checkInterrupted();
            try {
                acquireLookup(lookup);
                return;
            } catch (IOException ex) {
                if (attempt == attempts) throw ex;
                log.warn("ONS lookup {} failed (attempt {}/{}): {}", lookup.filename,
                        attempt, attempts, ex.getMessage());
                Thread.sleep(configuration.getRetryDelayMs());
            }
        }
    }

    private void acquireLookup(Lookup lookup) throws IOException, InterruptedException {
        Path target = getLookupPath(lookup);
        String key = lookup.progressKey;
        progressService.start(key, "Checking " + lookup.filename, -1, "bytes");
        Path temporary = null;
        try {
            Files.createDirectories(target.getParent());
            if (isLookupAvailable(lookup)) {
                long size = Files.size(target);
                progressService.start(key, "Validating " + lookup.filename, size, "bytes");
                progressService.skip(key, "Existing validated CSV reused.");
                return;
            }
            HttpRequest request = HttpRequest.newBuilder(URI.create(lookup.getDownloadUrl()))
                    .timeout(Duration.ofMinutes(2)).GET().build();
            // Buffer only a bounded CSV response; reject HTML/JSON via the shared parser.
            HttpResponse<InputStream> response = lookupClient.send(request,
                    HttpResponse.BodyHandlers.ofInputStream());
            try (InputStream input = response.body()) {
                if (response.statusCode() != 200) {
                    throw new IOException("ONS lookup HTTP " + response.statusCode());
                }
                long total = response.headers().firstValueAsLong("Content-Length").orElse(-1);
                if (total > MAX_LOOKUP_BYTES) throw new IOException("ONS lookup exceeds size limit.");
                temporary = Files.createTempFile(target.getParent(), "lookup-", ".part");
                progressService.start(key, "Downloading " + lookup.filename, total, "bytes");
                long count = 0;
                byte[] buffer = new byte[8192];
                try (var output = Files.newOutputStream(temporary)) {
                    int n;
                    while ((n = input.read(buffer)) != -1) {
                        checkInterrupted();
                        count += n;
                        if (count > MAX_LOOKUP_BYTES) throw new IOException("ONS lookup exceeds size limit.");
                        output.write(buffer, 0, n);
                        progressService.update(key, count, "Receiving CSV");
                    }
                }
                if (total >= 0 && total != count) throw new IOException("Incomplete ONS CSV response.");
                validateLookup(lookup, temporary);
                checkInterrupted();
                Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
                progressService.complete(key, "Validated ONS CSV available.");
            }
        } catch (IOException | InterruptedException | RuntimeException ex) {
            progressService.fail(key, Objects.toString(ex.getMessage(), "ONS lookup acquisition failed."));
            throw ex;
        } finally {
            if (temporary != null) {
                try { Files.deleteIfExists(temporary); }
                catch (IOException ex) { log.warn("Could not clean temporary CSV: {}", temporary, ex); }
            }
        }
    }

    public Path getArchivePath(Dataset dataset) {
        return configuration.getDownloadDirectory().resolve("ons-2024")
                .resolve(dataset.getDirectory() + ".shp.zip");
    }

    public Path getDatasetDirectory(Dataset dataset) {
        return configuration.getExtractedDirectory().resolve("ons-2024")
                .resolve(dataset.getDirectory());
    }

    public Path getShapefile(Dataset dataset) throws IOException {
        Path directory = getDatasetDirectory(dataset);
        if (!Files.isDirectory(directory)) {
            throw new IOException("ONS dataset directory missing: " + directory);
        }
        try (var files = Files.walk(directory)) {
            List<Path> matches = files.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".shp"))
                    .toList();
            if (matches.size() != 1) {
                throw new IOException("Expected exactly one ONS shapefile in " + directory
                        + "; found " + matches.size());
            }
            return matches.getFirst();
        }
    }

    private void validateDataset(Dataset dataset) throws IOException {
        Path archive = getArchivePath(dataset);
        if (!Files.isRegularFile(archive) || Files.size(archive) == 0) {
            throw new IOException("Missing or empty ONS archive: " + archive);
        }
        if (!Files.isRegularFile(getDatasetDirectory(dataset).resolve(".extraction-complete"))) {
            throw new IOException("ONS extraction completion marker missing: " + dataset.getDirectory());
        }
        Path shape = getShapefile(dataset);
        String filename = shape.getFileName().toString();
        String stem = filename.substring(0, filename.length() - 4);
        try (var files = Files.list(shape.getParent())) {
            List<Path> components = files.filter(Files::isRegularFile).toList();
            for (String extension : List.of(".shp", ".shx", ".dbf", ".prj")) {
                String expected = stem + extension;
                List<Path> matches = components.stream()
                        .filter(path -> path.getFileName().toString().equalsIgnoreCase(expected)).toList();
                if (matches.size() != 1 || Files.size(matches.getFirst()) == 0) {
                    throw new IOException("Missing, ambiguous or empty ONS shapefile component: " + expected);
                }
            }
        }
    }

    /** Local file completeness, not a validation of administrative coverage. */
    public boolean isAvailable(Dataset dataset) {
        try {
            validateDataset(dataset);
            return true;
        } catch (IOException ex) {
            return false;
        }
    }

    public boolean isAvailable() {
        for (Dataset dataset : REGIONAL_DATASETS) {
            if (!isAvailable(dataset)) return false;
        }
        return true;
    }

    public boolean isRunning() { return running.get(); }

    public String getDownloadProgressKey(Dataset dataset) {
        return geographicFileService.downloadKey(getArchivePath(dataset));
    }

    public String getExtractionProgressKey(Dataset dataset) {
        return geographicFileService.extractionKey(getDatasetDirectory(dataset));
    }

    public ProgressSnapshot getProgress() { return progressService.get(PROGRESS_KEY); }

    public ProgressSnapshot getDownloadProgress(Dataset dataset) {
        return labelProgress(dataset, progressService.get(getDownloadProgressKey(dataset)));
    }

    public ProgressSnapshot getExtractionProgress(Dataset dataset) {
        return labelProgress(dataset, progressService.get(getExtractionProgressKey(dataset)));
    }

    private ProgressSnapshot labelProgress(Dataset dataset, ProgressSnapshot p) {
        if (p == null) return null;
        return new ProgressSnapshot(p.key(), dataset.getTitle() + " - " + p.stage(),
                p.status(), p.processed(), p.total(), p.unit(), p.percentage(),
                p.unitsPerSecond(), p.elapsedSeconds(), p.estimatedRemainingSeconds(), p.message());
    }

    public Map<String, Object> getDetailedProgress() {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("ukAdministrativeDownload", getProgress());
        for (Dataset dataset : REGIONAL_DATASETS) {
            result.put(dataset.getProgressPrefix() + "Download", getDownloadProgress(dataset));
            result.put(dataset.getProgressPrefix() + "Extraction", getExtractionProgress(dataset));
        }
        return result;
    }

    private static void checkInterrupted() throws InterruptedException {
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedException("UK administrative acquisition interrupted.");
        }
    }
}
