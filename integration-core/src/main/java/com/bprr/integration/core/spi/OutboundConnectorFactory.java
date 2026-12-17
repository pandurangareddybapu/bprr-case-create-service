package com.bprr.integration.core.spi;

import com.bprr.integration.core.definition.ConnectorDefinition;

/**
 * SPI: one factory per connector type (e.g. {@code http}, {@code kafka}). Adding a module that contributes a
 * factory bean makes the type available to configuration without changing the core.
 */
public interface OutboundConnectorFactory {

    String type();

    /**
     * Creates a connector. Implementations bind and validate their protocol-specific settings
     * ({@code integration.connectors.<name>.<type>}) and fail fast with a descriptive message when invalid.
     */
    OutboundConnector create(String name, ConnectorDefinition definition);
}
