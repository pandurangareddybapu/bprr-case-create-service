package com.bprr.integration.core.spi;

import java.util.Map;

import com.bprr.integration.core.message.IntegrationMessage;

import tools.jackson.databind.JsonNode;

/**
 * @param message     envelope of the message being processed (for correlation / ids)
 * @param body        payload to send
 * @param rawBody     original bytes to send unchanged instead of {@code body} (dead-lettering); usually {@code null}
 * @param destination resolved destination (topic, path, ...); {@code null} means the connector default
 * @param headers     outbound headers (standard envelope headers plus configured ones)
 */
public record DeliveryRequest(IntegrationMessage message, JsonNode body, byte[] rawBody, String destination,
                              Map<String, String> headers) {

    public DeliveryRequest {
        headers = headers == null ? Map.of() : Map.copyOf(headers);
    }

    public DeliveryRequest(IntegrationMessage message, JsonNode body, String destination, Map<String, String> headers) {
        this(message, body, null, destination, headers);
    }

    public boolean hasRawBody() {
        return rawBody != null;
    }
}
