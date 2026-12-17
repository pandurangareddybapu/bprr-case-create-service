package com.bprr.integration.connector.http;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.web.client.RestClient;

import com.bprr.integration.core.definition.ConnectorDefinition;
import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;
import com.bprr.integration.core.message.IntegrationMessage;
import com.bprr.integration.core.spi.DeliveryRequest;
import com.bprr.integration.core.spi.OutboundConnector;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import tools.jackson.databind.json.JsonMapper;

class HttpConnectorFactoryTest {

    private final JsonMapper mapper = JsonMapper.builder().build();
    private HttpServer server;
    private final AtomicReference<HttpExchange> lastExchange = new AtomicReference<>();
    private final AtomicReference<String> lastBody = new AtomicReference<>();
    private volatile int status = 200;
    private volatile String response = "{\"id\":\"case-1\"}";
    private volatile long delayMillis;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            lastExchange.set(exchange);
            lastBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            try {
                Thread.sleep(delayMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
            if (bytes.length > 0) {
                exchange.getResponseBody().write(bytes);
            }
            exchange.close();
        });
        server.start();
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    private OutboundConnector connector(Map<String, String> extra) {
        var props = new java.util.HashMap<String, String>();
        props.put("integration.connectors.api.http.base-url", "http://127.0.0.1:" + server.getAddress().getPort());
        props.put("integration.connectors.api.http.path", "/default");
        props.put("integration.connectors.api.http.read-timeout", "300ms");
        props.putAll(extra);
        var binder = new Binder(new MapConfigurationPropertySource(props));
        var factory = new HttpConnectorFactory(binder,
                new StaticListableBeanFactory().getBeanProvider(RestClient.Builder.class),
                OAuth2InterceptorFactory.unavailable(), mapper);
        return factory.create("api", new ConnectorDefinition("http", true, null, null, null, null));
    }

    private DeliveryRequest request(String destination) {
        var message = new IntegrationMessage("m", "c", null, null, null, null, "ch", null, Instant.now(), Map.of(),
                null);
        return new DeliveryRequest(message, mapper.readTree("{\"title\":\"T\"}"), destination,
                Map.of("x-correlation-id", "c", "kafka_correlationid", "b64:AAEC"));
    }

    @Test
    void postsJsonWithHeadersAndCapturesResponse() {
        var result = connector(Map.of("integration.connectors.api.http.auth.type", "bearer",
                "integration.connectors.api.http.auth.token", "secret-token")).deliver(request("/cases"));

        assertThat(result.body().get("id").asString()).isEqualTo("case-1");
        assertThat(result.metadata()).containsEntry("status", 200);
        var exchange = lastExchange.get();
        assertThat(exchange.getRequestURI().getPath()).isEqualTo("/cases");
        assertThat(exchange.getRequestMethod()).isEqualTo("POST");
        assertThat(exchange.getRequestHeaders().getFirst("X-Correlation-Id")).isEqualTo("c");
        assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isEqualTo("Bearer secret-token");
        assertThat(exchange.getRequestHeaders().containsKey("Kafka_correlationid")).isFalse();
        assertThat(lastBody.get()).isEqualTo("{\"title\":\"T\"}");
    }

    @Test
    void usesDefaultPathWithoutDestination() {
        connector(Map.of()).deliver(request(null));
        assertThat(lastExchange.get().getRequestURI().getPath()).isEqualTo("/default");
    }

    @Test
    void classifiesStatusCodes() {
        var connector = connector(Map.of());
        status = 503;
        assertCategory(connector, ErrorCategory.TRANSIENT, "HTTP_503");
        status = 429;
        assertCategory(connector, ErrorCategory.THROTTLING, "HTTP_429");
        status = 400;
        response = "{\"error\":\"bad\"}";
        assertCategory(connector, ErrorCategory.PERMANENT, "HTTP_400");
        status = 401;
        assertCategory(connector, ErrorCategory.AUTHENTICATION, "HTTP_401");
    }

    @Test
    void timeoutsAreTransient() {
        delayMillis = 1_000;
        assertCategory(connector(Map.of()), ErrorCategory.TRANSIENT, "HTTP_TIMEOUT");
    }

    @Test
    void connectionFailuresAreTransient() {
        var connector = connector(Map.of());
        server.stop(0);
        assertThatThrownBy(() -> connector.deliver(request("/x")))
                .isInstanceOfSatisfying(IntegrationException.class,
                        e -> assertThat(e.category()).isEqualTo(ErrorCategory.TRANSIENT));
    }

    @Test
    void invalidConfigurationFailsFast() {
        assertThatThrownBy(() -> connector(Map.of("integration.connectors.api.http.auth.type", "bearer")))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("auth.token is required");
        assertThatThrownBy(() -> connector(Map.of("integration.connectors.api.http.auth.type", "oauth2",
                "integration.connectors.api.http.auth.registration-id", "x")))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("client_credentials");
    }

    private void assertCategory(OutboundConnector connector, ErrorCategory category, String code) {
        assertThatThrownBy(() -> connector.deliver(request("/x")))
                .isInstanceOfSatisfying(IntegrationException.class, e -> {
                    assertThat(e.category()).isEqualTo(category);
                    assertThat(e.code()).isEqualTo(code);
                });
    }
}
