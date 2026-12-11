package InSAR4SMCore.InSAR4SMImageVersioning;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@EnableScheduling
public class InSAR4SMImageScheduler {

    private static final Logger log =
            LoggerFactory.getLogger(InSAR4SMImageScheduler.class);

    private final InSAR4SMImageService imageService;

    public InSAR4SMImageScheduler(InSAR4SMImageService imageService) {
        this.imageService = imageService;
    }

    @Scheduled(
            initialDelay = 0,
            fixedDelayString = "${insar4sm.image.check-interval-ms:3600000}"
    )
    public void checkForImageUpdate() {

        try {
            log.info("Checking InSAR4SM image for updates...");

            imageService.pullLatestImage();

            log.info("InSAR4SM image is up to date.");

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("InSAR4SM image update interrupted.", e);

        } catch (Exception e) {
            log.error("Failed to update InSAR4SM image.", e);
        }
    }
}