package InSAR4SMCore.InSAR4SMDataAcquisition.AdministrativeBoundaries;

import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.EuropeBoundaryService;

import lombok.Getter;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.file.Path;
import java.util.Set;

@Getter
@Component
public class AdministrativeBoundaryConfiguration {

    @Value("${insar4sm.administrative.data-directory:data/administrative}")
    private String dataDirectory;

    @Value("${insar4sm.administrative.batch-size:500}")
    private int batchSize;

    @Value("${insar4sm.administrative.max-attempts:3}")
    private int maxAttempts;

    @Value("${insar4sm.administrative.retry-delay-ms:5000}")
    private long retryDelayMs;

    @Value("${insar4sm.administrative.download-delay-ms:2000}")
    private long downloadDelayMs;

    @Value("${insar4sm.administrative.simplification-tolerance:100}")
    private double simplificationTolerance;

    private final int sourceSrid = 4326;

    private final int storageSrid = 3035;

    private final int mapSrid = 4326;

    private final Set<String> countryCodes =
            Set.copyOf(
                    EuropeBoundaryService.EUROPE_COUNTRY_CODES
            );

    public Path getRootDirectory() {

        return Path.of(dataDirectory)
                .toAbsolutePath()
                .normalize();
    }

    public Path getDownloadDirectory() {

        return getRootDirectory()
                .resolve("downloads");
    }

    public Path getExtractedDirectory() {

        return getRootDirectory()
                .resolve("extracted");
    }

    public boolean isSupportedCountry(String countryCode) {

        return countryCode != null
                && countryCodes.contains(countryCode);
    }
}