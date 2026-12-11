package InSAR4SMCore.InSAR4SMImageVersioning;

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.core.DefaultDockerClientConfig;
import com.github.dockerjava.core.DockerClientImpl;
import com.github.dockerjava.httpclient5.ApacheDockerHttpClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class InSAR4SMImagePullConfig {

    @Bean(destroyMethod = "close")
    public DockerClient inSAR4SMImagePullClient() {

        var config = DefaultDockerClientConfig
                .createDefaultConfigBuilder()
                .build();

        var httpClient = new ApacheDockerHttpClient.Builder()
                .dockerHost(config.getDockerHost())
                .sslConfig(config.getSSLConfig())
                .build();

        return DockerClientImpl.getInstance(config, httpClient);
    }
}