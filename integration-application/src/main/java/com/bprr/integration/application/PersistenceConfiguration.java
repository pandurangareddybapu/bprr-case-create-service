package com.bprr.integration.application;

import java.time.Clock;
import java.time.Instant;
import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import com.bprr.integration.core.spi.ExecutionRecord;
import com.bprr.integration.core.spi.ExecutionStore;
import com.bprr.integration.core.spi.IdempotencyStore;
import com.bprr.integration.core.spi.RetainedPayload;
import com.bprr.integration.core.support.InMemoryExecutionStore;
import com.bprr.integration.core.support.InMemoryIdempotencyStore;
import com.bprr.integration.persistence.JdbcExecutionStore;
import com.bprr.integration.persistence.JdbcIdempotencyStore;
import com.bprr.integration.persistence.PayloadProtector;

import tools.jackson.databind.ObjectMapper;

/**
 * Operational persistence: JDBC (PostgreSQL) by default, in-memory for local runs
 * ({@code integration.persistence.type=memory}).
 */
@Configuration(proxyBeanMethods = false)
public class PersistenceConfiguration {

    private static final Logger log = LoggerFactory.getLogger(PersistenceConfiguration.class);

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(name = "integration.persistence.type", havingValue = "jdbc", matchIfMissing = true)
    static class Jdbc {

        @Bean
        ExecutionStore executionStore(JdbcClient jdbcClient, PlatformTransactionManager transactionManager,
                                      IntegrationProperties properties, ObjectMapper objectMapper,
                                      Clock integrationClock) {
            var persistence = properties.persistence();
            PayloadProtector protector = persistence.payloadEncryptionKey() == null
                    || persistence.payloadEncryptionKey().isBlank() ? null
                    : new PayloadProtector(persistence.payloadEncryptionKey(), persistence.payloadKeyId());
            var store = new JdbcExecutionStore(jdbcClient, new TransactionTemplate(transactionManager), protector,
                    objectMapper, integrationClock);
            return new RetentionAwareExecutionStore(store, store.supportsPayloadRetention());
        }

        @Bean
        IdempotencyStore idempotencyStore(JdbcClient jdbcClient, Clock integrationClock) {
            return new JdbcIdempotencyStore(jdbcClient, integrationClock);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(name = "integration.persistence.type", havingValue = "memory")
    static class Memory {

        @Bean
        ExecutionStore executionStore() {
            log.warn("In-memory operational store: not durable and not shared between replicas (local use only)");
            return new InMemoryExecutionStore(10_000);
        }

        @Bean
        IdempotencyStore idempotencyStore(Clock integrationClock) {
            return new InMemoryIdempotencyStore(integrationClock);
        }
    }

    @Bean
    Housekeeping integrationHousekeeping(ExecutionStore executionStore, IdempotencyStore idempotencyStore,
                                         IntegrationProperties properties, Clock integrationClock) {
        return new Housekeeping(executionStore, idempotencyStore, properties.persistence().executionRetention(),
                integrationClock);
    }

    /**
     * Applies the retention policy. Safe with several replicas: the deletes are idempotent.
     */
    public static class Housekeeping {

        private final ExecutionStore executionStore;
        private final IdempotencyStore idempotencyStore;
        private final Duration retention;
        private final Clock clock;

        Housekeeping(ExecutionStore executionStore, IdempotencyStore idempotencyStore, Duration retention,
                     Clock clock) {
            this.executionStore = executionStore;
            this.idempotencyStore = idempotencyStore;
            this.retention = retention;
            this.clock = clock;
        }

        @Scheduled(cron = "${integration.persistence.housekeeping-cron:0 17 * * * *}")
        public void purge() {
            int executions = executionStore.purgeBefore(clock.instant().minus(retention));
            int keys = idempotencyStore.purgeExpired();
            log.info("Housekeeping removed {} execution(s) and {} expired idempotency key(s)", executions, keys);
        }
    }

    /** Delegating store exposing whether payload retention is available (validated at start-up). */
    record RetentionAwareExecutionStore(ExecutionStore delegate, boolean supportsPayloadRetention)
            implements ExecutionStore, IntegrationConfiguration.RetentionAware {

        @Override
        public void started(ExecutionRecord record, RetainedPayload payload) {
            delegate.started(record, payload);
        }

        @Override
        public void finished(ExecutionRecord record) {
            delegate.finished(record);
        }

        @Override
        public java.util.Optional<ExecutionRecord> find(String messageId) {
            return delegate.find(messageId);
        }

        @Override
        public java.util.List<ExecutionRecord> search(Query query) {
            return delegate.search(query);
        }

        @Override
        public java.util.Optional<RetainedPayload> payload(String messageId) {
            return delegate.payload(messageId);
        }

        @Override
        public int purgeBefore(Instant cutoff) {
            return delegate.purgeBefore(cutoff);
        }
    }
}
