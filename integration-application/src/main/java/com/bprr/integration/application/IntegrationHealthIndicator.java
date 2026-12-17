package com.bprr.integration.application;

import java.util.LinkedHashMap;
import java.util.List;

import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;

import com.bprr.integration.core.resilience.ConnectorRegistry;
import com.bprr.integration.core.spi.InboundChannelAdapter;

/**
 * Integration health: inbound channel status and connector circuit breakers. An open circuit is reported in the
 * details but keeps the service UP (it isolates one dependency; other integrations keep working).
 */
@Component("integration")
public class IntegrationHealthIndicator implements HealthIndicator {

    private final ConnectorRegistry connectors;
    private final List<InboundChannelAdapter> inboundAdapters;

    public IntegrationHealthIndicator(ConnectorRegistry connectors, List<InboundChannelAdapter> inboundAdapters) {
        this.connectors = connectors;
        this.inboundAdapters = inboundAdapters;
    }

    @Override
    public Health health() {
        var circuits = new LinkedHashMap<String, String>();
        connectors.all().forEach(c -> circuits.put(c.name(), c.circuitState()));
        var channels = new LinkedHashMap<String, String>();
        inboundAdapters.forEach(a -> channels.putAll(a.status()));
        boolean stopped = channels.values().stream().anyMatch("STOPPED"::equals);
        return (stopped ? Health.down() : Health.up())
                .withDetail("channels", channels)
                .withDetail("connectors", circuits)
                .build();
    }
}
