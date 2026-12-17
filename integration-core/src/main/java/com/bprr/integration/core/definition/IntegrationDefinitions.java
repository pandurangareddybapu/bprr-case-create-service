package com.bprr.integration.core.definition;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * The complete, immutable integration configuration: channels, routes and connectors, keyed by id.
 */
public record IntegrationDefinitions(String serviceId, Map<String, ChannelDefinition> channels,
                                     Map<String, RouteDefinition> routes,
                                     Map<String, ConnectorDefinition> connectors) {

    public IntegrationDefinitions {
        serviceId = serviceId == null || serviceId.isBlank() ? "integration-service" : serviceId;
        channels = copy(channels);
        routes = copy(routes);
        connectors = copy(connectors);
    }

    private static <T> Map<String, T> copy(Map<String, T> source) {
        return source == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(source));
    }

    public Optional<ChannelDefinition> channel(String id) {
        return Optional.ofNullable(id).map(channels::get);
    }

    public Optional<RouteDefinition> route(String id) {
        return Optional.ofNullable(id).map(routes::get);
    }

    public Optional<ConnectorDefinition> connector(String id) {
        return Optional.ofNullable(id).map(connectors::get);
    }
}
