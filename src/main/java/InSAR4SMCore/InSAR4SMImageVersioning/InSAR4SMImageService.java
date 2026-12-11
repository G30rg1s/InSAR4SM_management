package InSAR4SMCore.InSAR4SMImageVersioning;

import com.github.dockerjava.api.DockerClient;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

@Service
public class InSAR4SMImageService {

    private static final String IMAGE_NAME =
            "ghcr.io/g30rg1s/insar4sm_image";

    private static final String IMAGE_TAG = "latest";

    private final DockerClient dockerClient;

    public InSAR4SMImageService(
            @Qualifier("inSAR4SMImagePullClient")
            DockerClient dockerClient) {

        this.dockerClient = dockerClient;
    }

    public void pullLatestImage() throws InterruptedException {

        dockerClient.pullImageCmd(IMAGE_NAME)
                .withTag(IMAGE_TAG)
                .start()
                .awaitCompletion();
    }
}