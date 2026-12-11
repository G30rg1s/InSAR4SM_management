package InSAR4SMCore.InSAR4SMDataAcquisition.AOI;

import lombok.extern.slf4j.Slf4j;
import org.locationtech.jts.geom.Geometry;
import org.springframework.stereotype.Service;

import java.io.IOException;

@Slf4j
@Service
public class EuropeStudyAreaService {

    public Geometry buildStudyArea(Geometry europeBoundary)
            throws IOException, InterruptedException {

        if (europeBoundary == null
                || europeBoundary.isEmpty()
                || !europeBoundary.isValid()
                || europeBoundary.getDimension() != 2
                || europeBoundary.getSRID() != 4326) {

            throw new IllegalArgumentException(
                    "A valid European boundary in EPSG:4326 is required."
            );
        }

        log.info("European study area validated successfully.");

        return europeBoundary.copy();
    }
}