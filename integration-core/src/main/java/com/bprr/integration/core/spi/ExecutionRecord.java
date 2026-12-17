package com.bprr.integration.core.spi;

import java.time.Instant;

/**
 * Technical execution metadata. Contains no business data; payload is only kept when the route opts in
 * ({@code retain-payload}) and then stored encrypted by the persistence adapter.
 */
public record ExecutionRecord(String messageId, String correlationId, String causationId, String channelId,
                              String routeId, String messageType, String clientId, String transport,
                              String idempotencyKey, ExecutionStatus status, String errorCategory, String errorCode,
                              String errorMessage, boolean deadLettered, Instant receivedAt, Instant completedAt) {

    public ExecutionRecord finish(ExecutionStatus newStatus, String category, String code, String message,
                                  boolean dlq, Instant at) {
        return new ExecutionRecord(messageId, correlationId, causationId, channelId, routeId, messageType, clientId,
                transport, idempotencyKey, newStatus, category, code, message, dlq, receivedAt, at);
    }

    public ExecutionRecord withIdempotencyKey(String key) {
        return new ExecutionRecord(messageId, correlationId, causationId, channelId, routeId, messageType, clientId,
                transport, key, status, errorCategory, errorCode, errorMessage, deadLettered, receivedAt,
                completedAt);
    }
}
