package InSAR4SMCore.InSAR4SMDataAcquisition.AOI;

import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressService;
import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressSnapshot;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

@Slf4j
@Service
@RequiredArgsConstructor
public class GISCODataService {

    private static final String DATA_URL =
            "https://gisco-services.ec.europa.eu/distribution/v2/countries/shp/CNTR_RG_01M_2024_4326.shp.zip";

    private static final String DATASET_NAME =
            "CNTR_RG_01M_2024_4326";

    private static final String ARCHIVE_NAME =
            "gisco-countries-2024.zip";

    private final GeographicFileService geographicFileService;
    private final ProgressService progressService;

    @Value("${insar4sm.aoi.data-directory:data/aoi}")
    private String dataDirectory;

    public synchronized Path acquireData()
            throws IOException, InterruptedException {

        log.info("Checking GISCO country boundaries.");

        Path archive = geographicFileService.download(
                DATA_URL,
                getArchivePath()
        );

        Path extracted = geographicFileService.extractZip(
                archive,
                getExtractedDirectory()
        );

        if (!isAvailable()) {

            throw new IOException(
                    "GISCO dataset is incomplete."
            );
        }

        log.info("GISCO country boundaries are available.");

        return extracted;
    }

    public boolean isAvailable() {

        Path directory = getExtractedDirectory();

        if (!Files.isRegularFile(getArchivePath())) {
            return false;
        }

        if (!Files.isRegularFile(
                directory.resolve(".extraction-complete")
        )) {
            return false;
        }

        return isNonEmptyFile(
                directory.resolve(DATASET_NAME + ".shp")
        )
                && isNonEmptyFile(
                directory.resolve(DATASET_NAME + ".shx")
        )
                && isNonEmptyFile(
                directory.resolve(DATASET_NAME + ".dbf")
        )
                && isNonEmptyFile(
                directory.resolve(DATASET_NAME + ".prj")
        );
    }

    public Path getDirectory() {

        return Path.of(dataDirectory, "gisco")
                .toAbsolutePath()
                .normalize();
    }

    public Path getArchivePath() {

        return getDirectory().resolve(ARCHIVE_NAME);
    }

    public Path getExtractedDirectory() {

        return getDirectory().resolve("extracted");
    }

    public String getDownloadProgressKey() {

        return geographicFileService.downloadKey(
                getArchivePath()
        );
    }

    public String getExtractionProgressKey() {

        return geographicFileService.extractionKey(
                getExtractedDirectory()
        );
    }

    public ProgressSnapshot getDownloadProgress() {

        return progressService.get(
                getDownloadProgressKey()
        );
    }

    public ProgressSnapshot getExtractionProgress() {

        return progressService.get(
                getExtractionProgressKey()
        );
    }

    private boolean isNonEmptyFile(Path file) {

        try {

            return Files.isRegularFile(file)
                    && Files.size(file) > 0;

        } catch (IOException e) {

            return false;
        }
    }
}