package InSAR4SMCore.InSAR4SMManagement;

import InSAR4SMCore.InSAR4SMDataAcquisition.AOI.AOIService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.io.IOException;

@Slf4j
@Service
@RequiredArgsConstructor
public class InSAR4SMManagementService {

    private final AOIService aoiService;

    public void initialize()
            throws IOException, InterruptedException {

        log.info("Starting InSAR4SM initialization.");

        aoiService.initializeAOIs();

        log.info("InSAR4SM initialization completed.");
    }
}