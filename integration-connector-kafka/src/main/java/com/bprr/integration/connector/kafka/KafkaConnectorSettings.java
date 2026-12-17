package com.bprr.integration.connector.kafka;

import java.time.Duration;
import java.util.Map;

/**
 * {@code integration.connectors.<id>.kafka.*}
 *
 * @param defaultTopic       topic used when the target/reply does not resolve a destination
 * @param keyExpression      record key expression (default: correlation id, preserving per-conversation order)
 * @param sendTimeout        how long to wait for the broker acknowledgement
 * @param producerProperties native producer overrides (e.g. another cluster's {@code bootstrap.servers})
 */
public record KafkaConnectorSettings(String defaultTopic, String keyExpression, Duration sendTimeout,
                                     Map<String, String> producerProperties) {

    public static final String DEFAULT_KEY_EXPRESSION = "message.correlationId";

    public KafkaConnectorSettings {
        keyExpression = keyExpression == null || keyExpression.isBlank() ? DEFAULT_KEY_EXPRESSION : keyExpression;
        sendTimeout = sendTimeout == null ? Duration.ofSeconds(10) : sendTimeout;
        producerProperties = producerProperties == null ? Map.of() : Map.copyOf(producerProperties);
    }
}
