package InSAR4SMCore.InSAR4SMExecution.Configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class InSAR4SMJacksonConfiguration {

    @Bean
    public ObjectMapper insar4smObjectMapper() {

        ObjectMapper mapper = new ObjectMapper();

        mapper.findAndRegisterModules();

        mapper.disable(
                SerializationFeature.WRITE_DATES_AS_TIMESTAMPS
        );

        return mapper;
    }
}