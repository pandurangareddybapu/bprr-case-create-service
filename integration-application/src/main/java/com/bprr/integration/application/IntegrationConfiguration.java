package com.bprr.integration.application;

import java.time.Clock;
import java.util.List;
import java.util.TreeSet;
import java.util.stream.Collectors;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ResourceLoader;

import com.bprr.integration.core.definition.DefinitionValidator;
import com.bprr.integration.core.definition.IntegrationDefinitions;
import com.bprr.integration.core.pipeline.MessageProcessor;
import com.bprr.integration.core.pipeline.ReplayService;
import com.bprr.integration.core.resilience.ConnectorRegistry;
import com.bprr.integration.core.spi.ExecutionStore;
import com.bprr.integration.core.spi.ExpressionEngine;
import com.bprr.integration.core.spi.IdempotencyStore;
import com.bprr.integration.core.spi.InboundChannelAdapter;
import com.bprr.integration.core.spi.OutboundConnectorFactory;
import com.bprr.integration.core.spi.SchemaValidator;
import com.bprr.integration.mapping.JsonSchemaValidator;
import com.bprr.integration.mapping.SpelExpressionEngine;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import tools.jackson.databind.ObjectMapper;

/**
 * Assembles the pipeline from configuration. Configuration is validated as a whole at start-up: an invalid
 * channel/route/connector fails the deployment with a list of every problem.
 */
@Configuration(proxyBeanMethods = false)
public class IntegrationConfiguration {

    @Bean
    Clock integrationClock() {
        return Clock.systemUTC();
    }

    @Bean
    IntegrationDefinitions integrationDefinitions(IntegrationProperties properties) {
        return properties.toDefinitions();
    }

    @Bean
    ExpressionEngine expressionEngine(ObjectMapper objectMapper, Clock integrationClock) {
        return new SpelExpressionEngine(objectMapper, integrationClock);
    }

    @Bean
    SchemaValidator schemaValidator(ResourceLoader resourceLoader) {
        return new JsonSchemaValidator(resourceLoader);
    }

    @Bean
    ConnectorRegistry connectorRegistry(IntegrationDefinitions definitions, IntegrationProperties properties,
                                        List<OutboundConnectorFactory> factories,
                                        List<InboundChannelAdapter> inboundAdapters, ExpressionEngine expressions,
                                        SchemaValidator schemaValidator, ExecutionStore executionStore,
                                        ObjectProvider<MeterRegistry> meterRegistry) {
        var inboundTypes = inboundAdapters.stream().map(InboundChannelAdapter::type)
                .collect(Collectors.toCollection(TreeSet::new));
        var connectorTypes = factories.stream().map(OutboundConnectorFactory::type)
                .collect(Collectors.toCollection(TreeSet::new));
        var problems = new DefinitionValidator(expressions, schemaValidator)
                .validate(definitions, inboundTypes, connectorTypes);
        if (executionStore instanceof RetentionAware aware && !aware.supportsPayloadRetention()) {
            definitions.routes().forEach((id, route) -> {
                if (route.isRetainPayload()) {
                    problems.add("routes." + id + ".retain-payload requires "
                            + "integration.persistence.payload-encryption-key");
                }
            });
        }
        if (!problems.isEmpty()) {
            throw new IllegalStateException("Invalid integration configuration:\n - "
                    + String.join("\n - ", problems));
        }
        return new ConnectorRegistry(definitions, factories, meterRegistry.getIfAvailable(SimpleMeterRegistry::new));
    }

    @Bean
    MessageProcessor messageProcessor(IntegrationDefinitions definitions, ConnectorRegistry connectorRegistry,
                                      ExpressionEngine expressions, SchemaValidator schemaValidator,
                                      IdempotencyStore idempotencyStore, ExecutionStore executionStore,
                                      ObjectMapper objectMapper, ObjectProvider<ObservationRegistry> observations,
                                      ObjectProvider<MeterRegistry> meterRegistry, Clock integrationClock) {
        return new MessageProcessor(definitions, connectorRegistry, expressions, schemaValidator, idempotencyStore,
                executionStore, objectMapper, observations.getIfAvailable(() -> ObservationRegistry.NOOP),
                meterRegistry.getIfAvailable(SimpleMeterRegistry::new), integrationClock);
    }

    @Bean
    ReplayService replayService(MessageProcessor messageProcessor, ExecutionStore executionStore) {
        return new ReplayService(messageProcessor, executionStore);
    }

    /** Implemented by execution stores that can only retain payloads when an encryption key is configured. */
    public interface RetentionAware {
        boolean supportsPayloadRetention();
    }
}
