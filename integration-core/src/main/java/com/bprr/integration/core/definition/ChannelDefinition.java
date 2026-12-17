package com.bprr.integration.core.definition;

import java.util.List;
import java.util.Set;

import org.springframework.util.unit.DataSize;

/**
 * An inbound entry point (REST endpoint, Kafka subscription, ...). Transport-specific settings live in a sub-section
 * named after the type (e.g. {@code integration.channels.<id>.kafka}) and are bound by the owning adapter.
 *
 * @param type           adapter type, e.g. {@code rest} or {@code kafka}
 * @param enabled        whether the channel accepts traffic
 * @param description    free text for operators
 * @param route          default route
 * @param routes         optional content-based routing rules evaluated in order before the default route
 * @param allowedClients authenticated client ids allowed to use the channel (empty = any authenticated client)
 * @param maxPayloadSize maximum accepted payload size
 */
public record ChannelDefinition(String type, Boolean enabled, String description, String route,
                                List<ConditionalRoute> routes, Set<String> allowedClients, DataSize maxPayloadSize) {

    public static final DataSize DEFAULT_MAX_PAYLOAD = DataSize.ofMegabytes(1);

    public ChannelDefinition {
        enabled = enabled == null || enabled;
        routes = routes == null ? List.of() : List.copyOf(routes);
        allowedClients = allowedClients == null ? Set.of() : Set.copyOf(allowedClients);
        maxPayloadSize = maxPayloadSize == null ? DEFAULT_MAX_PAYLOAD : maxPayloadSize;
    }

    public boolean isEnabled() {
        return enabled;
    }

    /** A routing rule: when {@code when} (an expression) is true, the message goes to {@code route}. */
    public record ConditionalRoute(String when, String route) {
    }
}
