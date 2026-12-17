package com.bprr.integration.core.definition;

import java.util.Map;

/**
 * Reply to the requestor (request/reply). For synchronous channels (REST) the reply payload is also the HTTP
 * response body. When {@code connector} is set the reply is published, e.g. to the Kafka reply topic.
 *
 * @param enabled               whether a reply is produced
 * @param connector             connector used to publish the reply (optional for synchronous channels)
 * @param destination           literal reply destination
 * @param destinationExpression expression for the reply destination (e.g. {@code headers['kafka_replytopic']})
 * @param messageType           value of {@code x-message-type} on the reply
 * @param success               transform producing the success reply (default: captured response, else body)
 * @param error                 transform producing the error reply (default: standard error document)
 * @param onError               whether a reply is sent when processing fails
 * @param headers               header name to expression, added to the reply
 */
public record ReplyDefinition(Boolean enabled, String connector, String destination, String destinationExpression,
                              String messageType, TransformDefinition success, TransformDefinition error,
                              Boolean onError, Map<String, String> headers) {

    public static final ReplyDefinition DISABLED =
            new ReplyDefinition(false, null, null, null, null, null, null, false, null);

    public ReplyDefinition {
        enabled = enabled == null || enabled;
        onError = onError == null || onError;
        headers = headers == null ? Map.of() : Map.copyOf(headers);
    }

    public boolean isEnabled() {
        return enabled;
    }

    public boolean isOnError() {
        return onError;
    }
}
