package com.bprr.integration.application.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;

import com.bprr.integration.application.InboundIntegrationServiceApplication;

import tools.jackson.databind.json.JsonMapper;

/**
 * Demonstrates the reuse model: a new integration is added with configuration only (here as properties, in
 * production as a mounted YAML file), and invalid configuration stops the service from starting.
 */
class ConfigurationOnlyOnboardingTest {

    private static List<String> baseArgs() {
        return new ArrayList<>(List.of(
                "--spring.profiles.active=local",
                "--server.port=0",
                "--integration.channels.case-create-kafka.enabled=false",
                "--integration.security.api-keys.local-dev-client.key=onboarding-key"));
    }

    @Test
    void newIntegrationNeedsOnlyConfiguration() throws Exception {
        var args = baseArgs();
        args.addAll(List.of(
                "--integration.channels.order-status.type=rest",
                "--integration.channels.order-status.route=order-status",
                "--integration.routes.order-status.message-type=OrderStatusQuery",
                "--integration.routes.order-status.reply.success.fields.orderId=payload.orderId",
                "--integration.routes.order-status.reply.success.fields.status='RECEIVED'",
                "--integration.routes.order-status.reply.success.fields.meta.correlationId=message.correlationId",
                "--integration.routes.order-status.reply.success.fields.meta.priority="
                        + "payload.priority?.toUpperCase() ?: 'NORMAL'"));
        try (ConfigurableApplicationContext context = SpringApplication.run(
                InboundIntegrationServiceApplication.class, args.toArray(String[]::new))) {
            String port = context.getEnvironment().getProperty("local.server.port");
            var response = HttpClient.newHttpClient().send(HttpRequest.newBuilder(
                            URI.create("http://localhost:" + port + "/api/v1/inbound/order-status"))
                    .header("X-API-Key", "onboarding-key")
                    .header("X-Correlation-Id", "c-77")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"orderId\":\"o-1\",\"priority\":\"high\"}"))
                    .build(), HttpResponse.BodyHandlers.ofString());

            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(JsonMapper.builder().build().readTree(response.body())).isEqualTo(
                    JsonMapper.builder().build().readTree("{\"orderId\":\"o-1\",\"status\":\"RECEIVED\","
                            + "\"meta\":{\"correlationId\":\"c-77\",\"priority\":\"HIGH\"}}"));
        }
    }

    @Test
    void invalidConfigurationFailsStartupWithAllProblems() {
        var args = baseArgs();
        args.addAll(List.of(
                "--integration.channels.broken.type=rest",
                "--integration.channels.broken.route=does-not-exist",
                "--integration.routes.case-create.targets[0].connector=unknown-connector"));
        assertThatThrownBy(() -> SpringApplication.run(InboundIntegrationServiceApplication.class,
                args.toArray(String[]::new)).close())
                .rootCause()
                .hasMessageContaining("Invalid integration configuration")
                .hasMessageContaining("channels.broken.route references unknown route 'does-not-exist'")
                .hasMessageContaining("unknown connector 'unknown-connector'");
    }
}
