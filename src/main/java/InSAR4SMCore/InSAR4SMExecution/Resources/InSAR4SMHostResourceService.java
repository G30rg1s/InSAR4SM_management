package InSAR4SMCore.InSAR4SMExecution.Resources;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.core.JsonParser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Optional;

/** Reads host measurements published by the external Windows resource monitor. */
@Service
public class InSAR4SMHostResourceService {

    private static final Logger log = LoggerFactory.getLogger(InSAR4SMHostResourceService.class);
    private static final int MAX_SNAPSHOT_BYTES = 1024 * 1024;
    private final Path snapshotPath;
    private final InSAR4SMResourceConfiguration configuration;
    private final ObjectMapper mapper = new ObjectMapper().findAndRegisterModules()
            .registerModule(new SimpleModule().addDeserializer(Instant.class,
                    new JsonDeserializer<Instant>() {
                        @Override
                        public Instant deserialize(JsonParser parser, DeserializationContext context)
                                throws IOException {
                            return Instant.parse(parser.getText());
                        }
                    }));

    public InSAR4SMHostResourceService(
            InSAR4SMResourceConfiguration configuration,
            @Value("${insar4sm.resources.host-snapshot-path:/app/host-monitor/resources.json}")
            String snapshotPath) {
        this.configuration = configuration;
        this.snapshotPath = Path.of(snapshotPath).toAbsolutePath().normalize();
    }

    /** Missing, malformed or stale measurements are unavailable, never zero load. */
    public Optional<InSAR4SMResourceSnapshot.HostResources> readSnapshot() {
        try (InputStream input = Files.newInputStream(snapshotPath)) {
            byte[] bytes = input.readNBytes(MAX_SNAPSHOT_BYTES + 1);
            if (bytes.length == 0 || bytes.length > MAX_SNAPSHOT_BYTES) {
                log.warn("Host snapshot has invalid size: {} bytes", bytes.length);
                return Optional.empty();
            }
            var snapshot = mapper.readValue(bytes, InSAR4SMResourceSnapshot.HostResources.class);
            Instant now = Instant.now();
            if (snapshot == null || snapshot.measuredAt().isAfter(now)
                    || snapshot.measuredAt().isBefore(now.minusSeconds(configuration.getSnapshotMaxAgeSeconds()))) {
                log.warn("Host snapshot missing or outside allowed age: measuredAt={}, now={}, maxAgeSeconds={}",
                        snapshot == null ? null : snapshot.measuredAt(), now, configuration.getSnapshotMaxAgeSeconds());
                return Optional.empty();
            }
            return Optional.of(snapshot);
        } catch (IOException | RuntimeException exception) {
            log.warn("Host snapshot read failed at {}: {}", snapshotPath, exception.getClass().getName());
            if (exception instanceof com.fasterxml.jackson.databind.JsonMappingException mapping) {
                log.warn("Host snapshot JSON mapping failed at field path: {}", mapping.getPathReference());
            }
            return Optional.empty();
        }
    }
}
