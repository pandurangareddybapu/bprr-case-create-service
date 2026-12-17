package com.bprr.integration.connector.kafka;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * {@code integration.channels.<id>.kafka.*}
 *
 * @param topics             topics to subscribe to
 * @param groupId            consumer group (defaults to {@code spring.kafka.consumer.group-id} or the service id)
 * @param concurrency        consumer threads (bounded by partition count)
 * @param deadLetterTopic    container-level DLT for messages the pipeline could not handle (default {@code <topic>.DLT})
 * @param maxAttempts        container-level attempts for unhandled failures before the DLT
 * @param backoff            initial back-off between container-level attempts
 * @param consumerProperties native consumer overrides
 */
public record KafkaChannelSettings(List<String> topics, String groupId, Integer concurrency, String deadLetterTopic,
                                   Integer maxAttempts, Duration backoff, Map<String, String> consumerProperties) {

    public KafkaChannelSettings {
        topics = topics == null ? List.of() : List.copyOf(topics);
        concurrency = concurrency == null ? 1 : Math.max(1, concurrency);
        maxAttempts = maxAttempts == null ? 3 : Math.max(1, maxAttempts);
        backoff = backoff == null ? Duration.ofSeconds(1) : backoff;
        consumerProperties = consumerProperties == null ? Map.of() : Map.copyOf(consumerProperties);
    }
}
