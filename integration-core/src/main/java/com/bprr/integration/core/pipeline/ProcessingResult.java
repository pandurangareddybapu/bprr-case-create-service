package com.bprr.integration.core.pipeline;

import java.util.Map;

import com.bprr.integration.core.error.IntegrationException;

import tools.jackson.databind.JsonNode;

/**
 * Outcome of processing one inbound message. Inbound adapters translate it to their transport (HTTP status,
 * Kafka acknowledgement, ...).
 */
public sealed interface ProcessingResult {

    String messageId();

    String correlationId();

    String routeId();

    /**
     * @param reply    reply payload (or captured response when no reply is configured); may be {@code null}
     * @param delivery per-target technical delivery metadata
     */
    record Completed(String messageId, String correlationId, String routeId, JsonNode reply,
                     Map<String, Object> delivery) implements ProcessingResult {
    }

    record Duplicate(String messageId, String correlationId, String routeId, String originalMessageId,
                     boolean originalInProgress) implements ProcessingResult {
    }

    /**
     * @param deadLettered whether the message was parked on the route's dead-letter destination
     * @param errorReplied whether an error reply was published to the requestor
     * @param errorReply   the error reply document, if one was produced
     */
    record Failed(String messageId, String correlationId, String routeId, IntegrationException error,
                  boolean deadLettered, boolean errorReplied, JsonNode errorReply) implements ProcessingResult {
    }
}
