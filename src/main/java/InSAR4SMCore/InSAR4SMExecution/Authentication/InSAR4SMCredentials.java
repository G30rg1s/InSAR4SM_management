package InSAR4SMCore.InSAR4SMExecution.Authentication;

import com.fasterxml.jackson.annotation.JsonProperty;

public class InSAR4SMCredentials {

    @JsonProperty(access = JsonProperty.Access.WRITE_ONLY)
    private String nasaUsername;

    @JsonProperty(access = JsonProperty.Access.WRITE_ONLY)
    private String nasaPassword;

    @JsonProperty(access = JsonProperty.Access.WRITE_ONLY)
    private String copernicusApiToken;

    public InSAR4SMCredentials() {
    }

    public InSAR4SMCredentials(
            String nasaUsername,
            String nasaPassword,
            String copernicusApiToken) {

        this.nasaUsername = nasaUsername;
        this.nasaPassword = nasaPassword;
        this.copernicusApiToken = copernicusApiToken;
    }

    public String getNasaUsername() {
        return nasaUsername;
    }

    public void setNasaUsername(String nasaUsername) {
        this.nasaUsername = nasaUsername;
    }

    public String getNasaPassword() {
        return nasaPassword;
    }

    public void setNasaPassword(String nasaPassword) {
        this.nasaPassword = nasaPassword;
    }

    public String getCopernicusApiToken() {
        return copernicusApiToken;
    }

    public void setCopernicusApiToken(String copernicusApiToken) {
        this.copernicusApiToken = copernicusApiToken;
    }

    public boolean hasNasaCredentials() {
        return nasaUsername != null
                && !nasaUsername.isBlank()
                && nasaPassword != null
                && !nasaPassword.isBlank();
    }

    public boolean hasCopernicusCredentials() {
        return copernicusApiToken != null
                && !copernicusApiToken.isBlank();
    }

    public boolean isComplete() {
        return hasNasaCredentials()
                && hasCopernicusCredentials();
    }

    public void clear() {
        nasaUsername = null;
        nasaPassword = null;
        copernicusApiToken = null;
    }

    @Override
    public String toString() {
        return "InSAR4SMCredentials{REDACTED}";
    }
}