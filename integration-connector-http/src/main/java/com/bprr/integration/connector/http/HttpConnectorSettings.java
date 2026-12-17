package com.bprr.integration.connector.http;

import java.time.Duration;
import java.util.Map;

/**
 * {@code integration.connectors.<id>.http.*}
 *
 * @param baseUrl        base URL of the external system (required)
 * @param path           default path; a target/reply destination overrides it
 * @param method         HTTP method (default POST)
 * @param connectTimeout connection timeout
 * @param readTimeout    response timeout
 * @param headers        static headers (values may use {@code ${...}} placeholders for secrets)
 * @param auth           outbound authentication
 */
public record HttpConnectorSettings(String baseUrl, String path, String method, Duration connectTimeout,
                                    Duration readTimeout, Map<String, String> headers, Auth auth) {

    public HttpConnectorSettings {
        method = method == null || method.isBlank() ? "POST" : method.toUpperCase(java.util.Locale.ROOT);
        connectTimeout = connectTimeout == null ? Duration.ofSeconds(5) : connectTimeout;
        readTimeout = readTimeout == null ? Duration.ofSeconds(30) : readTimeout;
        headers = headers == null ? Map.of() : Map.copyOf(headers);
        auth = auth == null ? new Auth(null, null, null, null, null, null) : auth;
    }

    /**
     * Outbound credentials. Only references are kept in configuration: values come from the environment / secret
     * manager through {@code ${...}} placeholders and are never logged.
     *
     * @param type           {@code none}, {@code bearer}, {@code api-key}, {@code basic} or {@code oauth2}
     * @param headerName     header for {@code api-key} (default {@code X-API-Key})
     * @param token          bearer token or API key
     * @param username       basic auth user
     * @param password       basic auth password
     * @param registrationId Spring Security OAuth2 client registration ({@code client_credentials}) for {@code oauth2}
     */
    public record Auth(String type, String headerName, String token, String username, String password,
                       String registrationId) {

        public Auth {
            type = type == null || type.isBlank() ? "none" : type.toLowerCase(java.util.Locale.ROOT);
            headerName = headerName == null || headerName.isBlank() ? "X-API-Key" : headerName;
        }

        @Override
        public String toString() {
            return "Auth[type=" + type + ", registrationId=" + registrationId + "]";
        }
    }
}
