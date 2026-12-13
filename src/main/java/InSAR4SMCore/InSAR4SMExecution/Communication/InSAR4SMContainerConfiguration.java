package InSAR4SMCore.InSAR4SMExecution.Communication;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class InSAR4SMContainerConfiguration {

    @Value("${insar4sm.execution.image-name:ghcr.io/g30rg1s/insar4sm_image}")
    private String imageName;

    @Value("${insar4sm.execution.image-tag:latest}")
    private String imageTag;

    @Value("${insar4sm.execution.shared-volume:insar4sm-shared-data}")
    private String sharedVolumeName;

    @Value("${insar4sm.execution.container-data-directory:/data}")
    private String containerDataDirectory;

    @Value("${insar4sm.execution.container-working-directory:/app}")
    private String containerWorkingDirectory;

    @Value("${insar4sm.execution.python-module:insar4sm.java_service_integration}")
    private String pythonModule;

    @Value("${insar4sm.execution.container-name-prefix:insar4sm-execution}")
    private String containerNamePrefix;

    @Value("${insar4sm.execution.container-stop-timeout-seconds:60}")
    private int containerStopTimeoutSeconds;

    @Value("${insar4sm.execution.remove-container-after-completion:true}")
    private boolean removeContainerAfterCompletion;

    public String getImageName() {
        return imageName;
    }

    public String getImageTag() {
        return imageTag;
    }

    public String getImageReference() {
        return imageName + ":" + imageTag;
    }

    public String getSharedVolumeName() {
        return sharedVolumeName;
    }

    public String getContainerDataDirectory() {
        return containerDataDirectory;
    }

    public String getContainerWorkingDirectory() {
        return containerWorkingDirectory;
    }

    public String getPythonModule() {
        return pythonModule;
    }

    public String getContainerNamePrefix() {
        return containerNamePrefix;
    }

    public int getContainerStopTimeoutSeconds() {
        return containerStopTimeoutSeconds;
    }

    public boolean isRemoveContainerAfterCompletion() {
        return removeContainerAfterCompletion;
    }

    public String getAoiDirectory() {
        return containerDataDirectory + "/aois";
    }

    public String getSoilGridsDirectory() {
        return containerDataDirectory + "/soilgrids";
    }

    public String getDemDirectory() {
        return containerDataDirectory + "/dem";
    }

    public String getEra5Directory() {
        return containerDataDirectory + "/era5";
    }

    public String getSarDirectory() {
        return containerDataDirectory + "/sar";
    }

    public String getProcessingDirectory() {
        return containerDataDirectory + "/processing";
    }

    public String getResultsDirectory() {
        return containerDataDirectory + "/results";
    }

    public String getExecutionDirectory() {
        return containerDataDirectory + "/executions";
    }

    public String getInventoryDirectory() {
        return containerDataDirectory + "/inventory";
    }

    public String[] getPythonBaseCommand() {

        return new String[]{
                "python",
                "-u",
                "-m",
                pythonModule
        };
    }
}