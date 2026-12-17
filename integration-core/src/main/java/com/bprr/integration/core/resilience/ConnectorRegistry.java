package com.bprr.integration.core.resilience;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import com.bprr.integration.core.definition.IntegrationDefinitions;
import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;
import com.bprr.integration.core.spi.OutboundConnectorFactory;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * Builds every enabled connector from configuration through the matching {@link OutboundConnectorFactory} and wraps
 * it with resilience policies. Connector instances are isolated: each has its own retry, breaker and bulkhead.
 */
public final class ConnectorRegistry {

    private final Map<String, ResilientConnector> connectors;

    public ConnectorRegistry(IntegrationDefinitions definitions, List<OutboundConnectorFactory> factories,
                             MeterRegistry meterRegistry) {
        Map<String, OutboundConnectorFactory> byType = factories.stream()
                .collect(Collectors.toMap(OutboundConnectorFactory::type, Function.identity()));
        var built = new LinkedHashMap<String, ResilientConnector>();
        definitions.connectors().forEach((name, def) -> {
            if (!def.isEnabled()) {
                return;
            }
            var factory = byType.get(def.type());
            if (factory == null) {
                throw new IllegalStateException("Connector '" + name + "' has unsupported type '" + def.type()
                        + "'. Available types: " + byType.keySet());
            }
            built.put(name, new ResilientConnector(factory.create(name, def), def, meterRegistry));
        });
        this.connectors = Map.copyOf(built);
    }

    public ResilientConnector get(String name) {
        var connector = connectors.get(name);
        if (connector == null) {
            throw new IntegrationException(ErrorCategory.ROUTING, "CONNECTOR_UNAVAILABLE",
                    "Connector '" + name + "' is not configured or disabled");
        }
        return connector;
    }

    public Collection<ResilientConnector> all() {
        return connectors.values();
    }
}
