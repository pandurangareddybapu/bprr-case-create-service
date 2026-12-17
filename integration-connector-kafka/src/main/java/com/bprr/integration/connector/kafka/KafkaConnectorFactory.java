package com.bprr.integration.connector.kafka;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import com.bprr.integration.core.definition.ConnectorDefinition;
import com.bprr.integration.core.spi.ExpressionEngine;
import com.bprr.integration.core.spi.OutboundConnector;
import com.bprr.integration.core.spi.OutboundConnectorFactory;

import io.micrometer.observation.ObservationRegistry;
import tools.jackson.databind.ObjectMapper;

/**
 * Creates {@code type: kafka} connectors. Each connector gets its own producer, built from Boot's producer
 * configuration ({@code spring.kafka.*}, SSL bundles, connection details) plus per-connector overrides, so
 * connectors are isolated and may even target different clusters.
 */
public final class KafkaConnectorFactory implements OutboundConnectorFactory, AutoCloseable {

    public static final String TYPE = "kafka";

    private final Binder binder;
    private final ProducerFactory<?, ?> baseProducerFactory;
    private final ExpressionEngine expressions;
    private final ObjectMapper objectMapper;
    private final ObservationRegistry observationRegistry;
    private final List<DefaultKafkaProducerFactory<String, byte[]>> producerFactories = new CopyOnWriteArrayList<>();

    public KafkaConnectorFactory(Binder binder, ProducerFactory<?, ?> baseProducerFactory, ExpressionEngine expressions,
                                 ObjectMapper objectMapper, ObservationRegistry observationRegistry) {
        this.binder = binder;
        this.baseProducerFactory = baseProducerFactory;
        this.expressions = expressions;
        this.objectMapper = objectMapper;
        this.observationRegistry = observationRegistry;
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public OutboundConnector create(String name, ConnectorDefinition definition) {
        var settings = binder.bind("integration.connectors." + name + ".kafka", KafkaConnectorSettings.class)
                .orElseGet(() -> new KafkaConnectorSettings(null, null, null, null));
        Map<String, Object> props = new HashMap<>(baseProducerFactory.getConfigurationProperties());
        props.putAll(settings.producerProperties());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        props.putIfAbsent(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.putIfAbsent(ProducerConfig.ACKS_CONFIG, "all");
        // Bound the time send() may block on metadata (broker unreachable) by the connector's send timeout,
        // otherwise a synchronous caller could wait for the client default of 60s per attempt.
        props.putIfAbsent(ProducerConfig.MAX_BLOCK_MS_CONFIG, settings.sendTimeout().toMillis());
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "integration-" + name);
        var producerFactory = new DefaultKafkaProducerFactory<String, byte[]>(props);
        producerFactories.add(producerFactory);
        var template = new KafkaTemplate<>(producerFactory);
        template.setObservationEnabled(true);
        template.setObservationRegistry(observationRegistry);
        return new KafkaOutboundConnector(name, template, settings, expressions, objectMapper);
    }

    /** Closes the producers created for connectors. */
    @Override
    public void close() {
        producerFactories.forEach(DefaultKafkaProducerFactory::destroy);
    }
}
