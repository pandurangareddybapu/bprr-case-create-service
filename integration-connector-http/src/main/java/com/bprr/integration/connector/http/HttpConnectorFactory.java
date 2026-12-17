package com.bprr.integration.connector.http;

import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.http.client.ClientHttpRequestInterceptor;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import com.bprr.integration.core.definition.ConnectorDefinition;
import com.bprr.integration.core.spi.OutboundConnector;
import com.bprr.integration.core.spi.OutboundConnectorFactory;

import tools.jackson.databind.ObjectMapper;

/**
 * Creates {@code type: http} connectors. Each connector has its own {@link RestClient} (timeouts, base URL, auth),
 * cloned from Boot's observed {@code RestClient.Builder} so trace context is propagated.
 */
public final class HttpConnectorFactory implements OutboundConnectorFactory {

    public static final String TYPE = "http";

    private final Binder binder;
    private final ObjectProvider<RestClient.Builder> restClientBuilder;
    private final OAuth2InterceptorFactory oauth2;
    private final ObjectMapper objectMapper;

    public HttpConnectorFactory(Binder binder, ObjectProvider<RestClient.Builder> restClientBuilder,
                                OAuth2InterceptorFactory oauth2, ObjectMapper objectMapper) {
        this.binder = binder;
        this.restClientBuilder = restClientBuilder;
        this.oauth2 = oauth2;
        this.objectMapper = objectMapper;
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public OutboundConnector create(String name, ConnectorDefinition definition) {
        String prefix = "integration.connectors." + name + ".http";
        var settings = binder.bind(prefix, HttpConnectorSettings.class)
                .orElseThrow(() -> new IllegalStateException(prefix + ".base-url is required"));
        if (settings.baseUrl() == null || settings.baseUrl().isBlank()) {
            throw new IllegalStateException(prefix + ".base-url is required");
        }

        var httpClient = HttpClient.newBuilder()
                .connectTimeout(settings.connectTimeout())
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
        var requestFactory = new JdkClientHttpRequestFactory(httpClient);
        requestFactory.setReadTimeout(settings.readTimeout());

        RestClient.Builder builder = restClientBuilder.getIfAvailable(RestClient::builder).clone()
                .baseUrl(settings.baseUrl())
                .requestFactory(requestFactory)
                .defaultHeaders(h -> settings.headers().forEach(h::set));
        authInterceptor(prefix, settings.auth()).ifPresent(builder::requestInterceptor);
        return new HttpOutboundConnector(name, builder.build(), settings, objectMapper);
    }

    private java.util.Optional<ClientHttpRequestInterceptor> authInterceptor(String prefix,
                                                                            HttpConnectorSettings.Auth auth) {
        return java.util.Optional.ofNullable(switch (auth.type()) {
            case "none" -> null;
            case "bearer" -> staticHeader("Authorization", "Bearer " + require(prefix, "token", auth.token()));
            case "api-key" -> staticHeader(auth.headerName(), require(prefix, "token", auth.token()));
            case "basic" -> staticHeader("Authorization", "Basic " + Base64.getEncoder().encodeToString(
                    (require(prefix, "username", auth.username()) + ":" + require(prefix, "password", auth.password()))
                            .getBytes(StandardCharsets.UTF_8)));
            case "oauth2" -> oauth2.create(require(prefix, "registration-id", auth.registrationId()));
            default -> throw new IllegalStateException(prefix + ".auth.type '" + auth.type()
                    + "' is not one of none, bearer, api-key, basic, oauth2");
        });
    }

    private static ClientHttpRequestInterceptor staticHeader(String header, String value) {
        return (request, body, execution) -> {
            request.getHeaders().set(header, value);
            return execution.execute(request, body);
        };
    }

    private static String require(String prefix, String field, String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(prefix + ".auth." + field + " is required");
        }
        return value;
    }
}
