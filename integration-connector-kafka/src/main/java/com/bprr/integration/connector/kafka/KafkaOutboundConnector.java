package com.bprr.integration.connector.kafka;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;
import com.bprr.integration.core.spi.DeliveryRequest;
import com.bprr.integration.core.spi.DeliveryResult;
import com.bprr.integration.core.spi.ExpressionEngine;
import com.bprr.integration.core.spi.ExpressionScope;
import com.bprr.integration.core.spi.OutboundConnector;

import tools.jackson.databind.ObjectMapper;

/**
 * Publishes to Kafka and waits for the broker acknowledgement (so the pipeline knows the outcome and offsets are
 * only committed after successful hand-off).
 */
final class KafkaOutboundConnector implements OutboundConnector {

    private final String name;
    private final KafkaTemplate<String, byte[]> template;
    private final KafkaConnectorSettings settings;
    private final ExpressionEngine expressions;
    private final ObjectMapper objectMapper;

    KafkaOutboundConnector(String name, KafkaTemplate<String, byte[]> template, KafkaConnectorSettings settings,
                           ExpressionEngine expressions, ObjectMapper objectMapper) {
        this.name = name;
        this.template = template;
        this.settings = settings;
        this.expressions = expressions;
        this.objectMapper = objectMapper;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public String type() {
        return KafkaConnectorFactory.TYPE;
    }

    @Override
    public DeliveryResult deliver(DeliveryRequest request) {
        String topic = request.destination() != null ? request.destination() : settings.defaultTopic();
        if (topic == null || topic.isBlank()) {
            throw new IntegrationException(ErrorCategory.ROUTING, "NO_DESTINATION",
                    "Kafka connector '" + name + "' has no destination topic");
        }
        String key = expressions.evaluateString(settings.keyExpression(),
                ExpressionScope.of(request.message(), null).withBody(request.body()));
        byte[] value = request.hasRawBody() ? request.rawBody()
                : request.body() == null ? null : objectMapper.writeValueAsBytes(request.body());

        var record = new ProducerRecord<String, byte[]>(topic, null, key, value);
        request.headers().forEach((header, headerValue) -> record.headers().add(header, KafkaHeaders.toBytes(headerValue)));
        if (!request.hasRawBody()) {
            record.headers().remove("content-type");
            record.headers().add("content-type", "application/json".getBytes(StandardCharsets.UTF_8));
        }
        try {
            SendResult<String, byte[]> result = template.send(record)
                    .get(settings.sendTimeout().toMillis(), TimeUnit.MILLISECONDS);
            var metadata = new LinkedHashMap<String, Object>();
            metadata.put("topic", result.getRecordMetadata().topic());
            metadata.put("partition", result.getRecordMetadata().partition());
            metadata.put("offset", result.getRecordMetadata().offset());
            return DeliveryResult.of(null, metadata);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IntegrationException(ErrorCategory.TRANSIENT, "INTERRUPTED", "Interrupted while publishing", e);
        } catch (TimeoutException e) {
            throw new IntegrationException(ErrorCategory.TRANSIENT, "BROKER_TIMEOUT",
                    "No acknowledgement from Kafka within " + settings.sendTimeout(), e);
        } catch (ExecutionException e) {
            throw classify(e.getCause() != null ? e.getCause() : e, topic);
        } catch (RuntimeException e) {
            throw classify(e, topic);
        }
    }

    private IntegrationException classify(Throwable cause, String topic) {
        Throwable root = cause;
        while (root.getCause() != null && root.getCause() != root
                && !(root instanceof org.apache.kafka.common.KafkaException)) {
            root = root.getCause();
        }
        String msg = "Publishing to '" + topic + "' failed: " + root.getMessage();
        return switch (root) {
            case AuthenticationException e -> new IntegrationException(ErrorCategory.AUTHENTICATION, "BROKER_AUTHENTICATION", msg, e);
            case AuthorizationException e -> new IntegrationException(ErrorCategory.AUTHORIZATION, "BROKER_AUTHORIZATION", msg, e);
            case RecordTooLargeException e -> new IntegrationException(ErrorCategory.PERMANENT, "RECORD_TOO_LARGE", msg, e);
            case InvalidTopicException e -> new IntegrationException(ErrorCategory.PERMANENT, "INVALID_TOPIC", msg, e);
            case SerializationException e -> new IntegrationException(ErrorCategory.PERMANENT, "SERIALIZATION", msg, e);
            default -> new IntegrationException(ErrorCategory.TRANSIENT, "BROKER_UNAVAILABLE", msg, root);
        };
    }
}
