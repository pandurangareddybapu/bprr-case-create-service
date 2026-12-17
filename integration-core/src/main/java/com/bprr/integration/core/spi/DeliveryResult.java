package com.bprr.integration.core.spi;

import java.util.Map;

import tools.jackson.databind.JsonNode;

/**
 * @param body     response payload, {@code null} for fire-and-forget transports
 * @param metadata technical metadata (status code, topic, partition, offset ...)
 */
public record DeliveryResult(JsonNode body, Map<String, Object> metadata) {

    public DeliveryResult {
        metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
    }

    public static DeliveryResult of(JsonNode body, Map<String, Object> metadata) {
        return new DeliveryResult(body, metadata);
    }
}
