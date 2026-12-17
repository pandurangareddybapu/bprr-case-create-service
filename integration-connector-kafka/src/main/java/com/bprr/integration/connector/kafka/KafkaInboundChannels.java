package com.bprr.integration.connector.kafka;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

import com.bprr.integration.core.definition.ChannelDefinition;
import com.bprr.integration.core.definition.IntegrationDefinitions;
import com.bprr.integration.core.error.IntegrationException;
import com.bprr.integration.core.message.InboundRequest;
import com.bprr.integration.core.pipeline.MessageProcessor;
import com.bprr.integration.core.pipeline.ProcessingResult;
import com.bprr.integration.core.spi.InboundChannelAdapter;

import io.micrometer.observation.ObservationRegistry;

/**
 * Creates one listener container per {@code type: kafka} channel from configuration - no code per integration.
 * <p>
 * Delivery semantics: at-least-once. The offset is committed only after the pipeline finished (record ack mode).
 * Failures the pipeline handled (dead-lettered or answered with an error reply) are acknowledged. Anything else is
 * retried by the container with back-off (non-retryable failures skip retries) and finally published to the
 * channel's container-level dead-letter topic, so no message is silently lost.
 */
public final class KafkaInboundChannels implements InboundChannelAdapter, SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(KafkaInboundChannels.class);

    private final IntegrationDefinitions definitions;
    private final ObjectProvider<MessageProcessor> processor;
    private final ConsumerFactory<?, ?> baseConsumerFactory;
    private final ProducerFactory<?, ?> baseProducerFactory;
    private final String defaultGroupId;
    private final Binder binder;
    private final ObservationRegistry observationRegistry;
    private final Map<String, ConcurrentMessageListenerContainer<String, byte[]>> containers = new LinkedHashMap<>();
    private final List<DefaultKafkaProducerFactory<String, byte[]>> dltProducers = new ArrayList<>();
    private volatile boolean running;

    public KafkaInboundChannels(IntegrationDefinitions definitions, ObjectProvider<MessageProcessor> processor,
                                ConsumerFactory<?, ?> baseConsumerFactory, ProducerFactory<?, ?> baseProducerFactory,
                                String defaultGroupId, Binder binder,
                                ObservationRegistry observationRegistry) {
        this.definitions = definitions;
        this.processor = processor;
        this.baseConsumerFactory = baseConsumerFactory;
        this.baseProducerFactory = baseProducerFactory;
        this.defaultGroupId = defaultGroupId;
        this.binder = binder;
        this.observationRegistry = observationRegistry;
    }

    @Override
    public String type() {
        return KafkaConnectorFactory.TYPE;
    }

    @Override
    public Map<String, String> status() {
        var status = new LinkedHashMap<String, String>();
        definitions.channels().forEach((id, channel) -> {
            if (KafkaConnectorFactory.TYPE.equals(channel.type())) {
                var container = containers.get(id);
                status.put(id, container == null ? "DISABLED"
                        : container.isRunning() ? (container.isContainerPaused() ? "PAUSED" : "RUNNING") : "STOPPED");
            }
        });
        return status;
    }

    @Override
    public synchronized void start() {
        definitions.channels().forEach((id, channel) -> {
            if (KafkaConnectorFactory.TYPE.equals(channel.type()) && channel.isEnabled()) {
                var container = containers.computeIfAbsent(id, key -> createContainer(key, channel));
                container.start();
                log.info("Kafka channel '{}' started on topics {}", id,
                        List.of(container.getContainerProperties().getTopics()));
            }
        });
        running = true;
    }

    @Override
    public synchronized void stop() {
        containers.values().forEach(ConcurrentMessageListenerContainer::stop);
        dltProducers.forEach(DefaultKafkaProducerFactory::destroy);
        dltProducers.clear();
        containers.clear();
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** Start after every other bean, stop first, so in-flight records finish before producers close. */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 100;
    }

    private ConcurrentMessageListenerContainer<String, byte[]> createContainer(String channelId,
                                                                              ChannelDefinition channel) {
        var settings = binder.bind("integration.channels." + channelId + ".kafka", KafkaChannelSettings.class)
                .orElseThrow(() -> new IllegalStateException("Kafka channel '" + channelId
                        + "' requires 'integration.channels." + channelId + ".kafka.topics'"));
        if (settings.topics().isEmpty()) {
            throw new IllegalStateException("Kafka channel '" + channelId + "' has no topics");
        }

        Map<String, Object> consumerProps = new HashMap<>(baseConsumerFactory.getConfigurationProperties());
        consumerProps.putAll(settings.consumerProperties());
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        consumerProps.putIfAbsent(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        var consumerFactory = new DefaultKafkaConsumerFactory<String, byte[]>(consumerProps);

        var containerProps = new ContainerProperties(settings.topics().toArray(String[]::new));
        String groupId = settings.groupId() != null ? settings.groupId()
                : defaultGroupId != null ? defaultGroupId : definitions.serviceId();
        containerProps.setGroupId(groupId);
        containerProps.setClientId("integration-" + channelId);
        containerProps.setAckMode(ContainerProperties.AckMode.RECORD);
        containerProps.setObservationEnabled(true);
        containerProps.setObservationRegistry(observationRegistry);
        containerProps.setMessageListener((MessageListener<String, byte[]>) record -> handle(channelId, record));

        var container = new ConcurrentMessageListenerContainer<>(consumerFactory, containerProps);
        container.setConcurrency(settings.concurrency());
        container.setBeanName("integration-channel-" + channelId);
        container.setCommonErrorHandler(errorHandler(channelId, settings));
        return container;
    }

    private DefaultErrorHandler errorHandler(String channelId, KafkaChannelSettings settings) {
        Map<String, Object> producerProps = new HashMap<>(baseProducerFactory.getConfigurationProperties());
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        producerProps.put(ProducerConfig.CLIENT_ID_CONFIG, "integration-dlt-" + channelId);
        var producerFactory = new DefaultKafkaProducerFactory<String, byte[]>(producerProps);
        dltProducers.add(producerFactory);
        var recoverer = new DeadLetterPublishingRecoverer(new KafkaTemplate<>(producerFactory),
                (ConsumerRecord<?, ?> record, Exception ex) -> new TopicPartition(
                        settings.deadLetterTopic() != null ? settings.deadLetterTopic() : record.topic() + ".DLT",
                        -1));
        var backOff = new ExponentialBackOffWithMaxRetries(settings.maxAttempts() - 1);
        backOff.setInitialInterval(settings.backoff().toMillis());
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(Math.max(settings.backoff().toMillis(), 30_000));
        var handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(NonRetryableInboundException.class);
        return handler;
    }

    private void handle(String channelId, ConsumerRecord<String, byte[]> record) {
        Map<String, String> headers = new LinkedHashMap<>(KafkaHeaders.toMap(record.headers()));
        if (record.key() != null) {
            headers.put("kafka-key", record.key());
        }
        headers.put("kafka-topic", record.topic());
        String transport = "kafka:" + record.topic() + "/" + record.partition() + "@" + record.offset();
        ProcessingResult result;
        try {
            result = processor.getObject().process(new InboundRequest(channelId, record.value(), headers, null,
                    transport));
        } catch (IntegrationException e) {
            throw e.retryable() ? e : new NonRetryableInboundException(e);
        }
        if (result instanceof ProcessingResult.Failed failed && !failed.deadLettered() && !failed.errorReplied()) {
            // Not handled by the route: let the container retry / publish to its DLT.
            IntegrationException error = failed.error();
            throw error.retryable() ? error : new NonRetryableInboundException(error);
        }
    }

    /** Marks failures that must not be retried by the container (sent straight to the DLT). */
    static final class NonRetryableInboundException extends RuntimeException {
        NonRetryableInboundException(IntegrationException cause) {
            super(cause.getMessage(), cause);
        }
    }
}
