package com.bprr.integration.core.spi;

/**
 * Port for delivering a message to an external system. Implementations live in connector modules and must translate
 * every protocol failure into an {@link com.bprr.integration.core.error.IntegrationException} with the correct
 * {@link com.bprr.integration.core.error.ErrorCategory} (transient vs permanent etc.).
 * Retry, circuit breaking and bulkheads are applied around the connector by the core; implementations perform a
 * single attempt.
 */
public interface OutboundConnector {

    String name();

    String type();

    DeliveryResult deliver(DeliveryRequest request);
}
