package com.bprr.integration.api.security;

import java.util.List;
import java.util.Map;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * {@code integration.security.*}
 *
 * @param mode           {@code oauth2} (JWT resource server, recommended), {@code api-key}, or {@code none}
 *                       (local development only)
 * @param adminAuthority authority required for {@code /api/v1/admin/**}
 * @param clientIdClaims JWT claims tried in order to identify the calling client
 * @param apiKeys        client id to API key settings ({@code api-key} mode)
 */
@ConfigurationProperties("integration.security")
public record IntegrationSecurityProperties(String mode, String adminAuthority, List<String> clientIdClaims,
                                            Map<String, ApiKeyClient> apiKeys) {

    public IntegrationSecurityProperties {
        mode = mode == null || mode.isBlank() ? "oauth2" : mode;
        adminAuthority = adminAuthority == null || adminAuthority.isBlank()
                ? "SCOPE_integration.admin" : adminAuthority;
        clientIdClaims = clientIdClaims == null || clientIdClaims.isEmpty()
                ? List.of("azp", "client_id", "sub") : List.copyOf(clientIdClaims);
        apiKeys = apiKeys == null ? Map.of() : Map.copyOf(apiKeys);
    }

    /**
     * @param key         the API key, injected from the secret manager via {@code ${...}}
     * @param authorities granted authorities (e.g. {@code SCOPE_integration.admin})
     */
    public record ApiKeyClient(String key, List<String> authorities) {

        public ApiKeyClient {
            authorities = authorities == null ? List.of() : List.copyOf(authorities);
        }

        @Override
        public String toString() {
            return "ApiKeyClient[authorities=" + authorities + "]";
        }
    }
}
