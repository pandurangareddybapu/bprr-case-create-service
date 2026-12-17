package com.bprr.integration.core.spi;

import java.util.LinkedHashMap;
import java.util.Map;

import com.bprr.integration.core.message.IntegrationMessage;

import tools.jackson.databind.JsonNode;

/**
 * Variables visible to configuration expressions.
 * <ul>
 *     <li>{@code payload} – the original inbound payload</li>
 *     <li>{@code body} – the transformed route body (after the route transform)</li>
 *     <li>{@code response} – captured response of the last target</li>
 *     <li>{@code headers} – normalised inbound headers</li>
 *     <li>{@code message} – envelope fields (messageId, correlationId, messageType, ...)</li>
 *     <li>{@code error} – error details (category, code, message, details) in error replies</li>
 *     <li>{@code route}, {@code channel} – ids</li>
 * </ul>
 */
public record ExpressionScope(IntegrationMessage message, String route, JsonNode body, JsonNode response,
                              Map<String, Object> error) {

    public static ExpressionScope of(IntegrationMessage message, String route) {
        return new ExpressionScope(message, route, null, null, null);
    }

    public ExpressionScope withBody(JsonNode newBody) {
        return new ExpressionScope(message, route, newBody, response, error);
    }

    public ExpressionScope withResponse(JsonNode newResponse) {
        return new ExpressionScope(message, route, body, newResponse, error);
    }

    public ExpressionScope withError(Map<String, Object> newError) {
        return new ExpressionScope(message, route, body, response, newError);
    }

    /** Envelope fields exposed as {@code message.*}. */
    public Map<String, Object> messageFields() {
        var map = new LinkedHashMap<String, Object>();
        map.put("messageId", message.messageId());
        map.put("correlationId", message.correlationId());
        map.put("causationId", message.causationId());
        map.put("messageType", message.messageType());
        map.put("schemaVersion", message.schemaVersion());
        map.put("source", message.source());
        map.put("channel", message.channelId());
        map.put("clientId", message.clientId());
        map.put("receivedAt", message.receivedAt() == null ? null : message.receivedAt().toString());
        map.put("route", route);
        return map;
    }
}
