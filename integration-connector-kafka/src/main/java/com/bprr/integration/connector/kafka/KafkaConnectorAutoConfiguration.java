package com.bprr.integration.connector.kafka;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import com.bprr.integration.core.definition.IntegrationDefinitions;
import com.bprr.integration.core.pipeline.MessageProcessor;
import com.bprr.integration.core.spi.ExpressionEngine;

import io.micrometer.observation.ObservationRegistry;
import tools.jackson.databind.ObjectMapper;

/**
 * Contributes the {@code kafka} connector type and Kafka inbound channels when this module is on the class path.
 */
@AutoConfiguration(after = KafkaAutoConfiguration.class)
@ConditionalOnClass(KafkaTemplate.class)
@ConditionalOnBean(IntegrationDefinitions.class)
public class KafkaConnectorAutoConfiguration {

    @Bean
    KafkaConnectorFactory kafkaConnectorFactory(Environment environment, ProducerFactory<?, ?> kafkaProducerFactory,
                                                ExpressionEngine expressions, ObjectMapper objectMapper,
                                                ObjectProvider<ObservationRegistry> observationRegistry) {
        return new KafkaConnectorFactory(Binder.get(environment), kafkaProducerFactory, expressions, objectMapper,
                observationRegistry.getIfAvailable(() -> ObservationRegistry.NOOP));
    }

    @Bean
    KafkaInboundChannels kafkaInboundChannels(IntegrationDefinitions definitions,
                                              ObjectProvider<MessageProcessor> processor,
                                              ConsumerFactory<?, ?> kafkaConsumerFactory,
                                              ProducerFactory<?, ?> kafkaProducerFactory,
                                              KafkaProperties kafkaProperties, Environment environment,
                                              ObjectProvider<ObservationRegistry> observationRegistry) {
        return new KafkaInboundChannels(definitions, processor, kafkaConsumerFactory, kafkaProducerFactory,
                kafkaProperties.getConsumer().getGroupId(), Binder.get(environment),
                observationRegistry.getIfAvailable(() -> ObservationRegistry.NOOP));
    }
}
