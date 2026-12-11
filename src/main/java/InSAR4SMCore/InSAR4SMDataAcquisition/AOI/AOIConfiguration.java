package InSAR4SMCore.InSAR4SMDataAcquisition.AOI;

import lombok.Getter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;

@Getter
@Configuration
public class AOIConfiguration {

    @Value("${insar4sm.aoi.grid-size:4000}")
    private int gridSize;

    private final int srid = 3035;

    private final double gridOriginX = 0.0;

    private final double gridOriginY = 0.0;
}