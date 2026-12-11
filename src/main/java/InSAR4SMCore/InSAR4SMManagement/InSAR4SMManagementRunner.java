package InSAR4SMCore.InSAR4SMManagement;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class InSAR4SMManagementRunner implements ApplicationRunner {

    private final InSAR4SMManagementService managementService;

    @Value("${insar4sm.management.startup-task:none}")
    private String startupTask;

    @Override
    public void run(ApplicationArguments args) throws Exception {

        switch (startupTask) {

            case "none" ->
                    log.info("No management task selected.");

            case "aoi" ->
                    managementService.initialize();

            default ->
                    throw new IllegalArgumentException(
                            "Unknown startup task: " + startupTask
                    );
        }
    }
}