package com.bprr.integration.application;

import java.time.Duration;
import java.util.Map;

import org.springframework.boot.context.properties.ConfigurationProperties;

import com.bprr.integration.core.definition.ChannelDefinition;
import com.bprr.integration.core.definition.ConnectorDefinition;
import com.bprr.integration.core.definition.IntegrationDefinitions;
import com.bprr.integration.core.definition.RouteDefinition;

/**
 * Root of the integration configuration ({@code integration.*}). Everything an integration needs - channels,
 * routes, connectors - is declared here; no code change is required to add or change an integration.
 */
@ConfigurationProperties("integration")
public record IntegrationProperties(String serviceId, Map<String, ChannelDefinition> channels,
                                    Map<String, RouteDefinition> routes,
                                    Map<String, ConnectorDefinition> connectors, Persistence persistence) {

    public IntegrationProperties {
        persistence = persistence == null ? new Persistence(null, null, null, null, null) : persistence;
    }

    public IntegrationDefinitions toDefinitions() {
        return new IntegrationDefinitions(serviceId, channels, routes, connectors);
    }

    /**
     * @param type                 {@code jdbc} (default, required for multiple replicas) or {@code memory}
     * @param executionRetention   how long execution records (and retained payloads) are kept
     * @param payloadEncryptionKey base64 AES-256 key for retained payloads (from the secret manager)
     * @param payloadKeyId         identifier of the key (rotation)
     * @param housekeepingCron     schedule of the retention / idempotency purge
     */
    public record Persistence(String type, Duration executionRetention, String payloadEncryptionKey,
                              String payloadKeyId, String housekeepingCron) {

        public Persistence {
            type = type == null || type.isBlank() ? "jdbc" : type;
            executionRetention = executionRetention == null ? Duration.ofDays(30) : executionRetention;
            housekeepingCron = housekeepingCron == null || housekeepingCron.isBlank()
                    ? "0 17 * * * *" : housekeepingCron;
        }

        @Override
        public String toString() {
            return "Persistence[type=" + type + ", executionRetention=" + executionRetention + "]";
        }
    }
}
