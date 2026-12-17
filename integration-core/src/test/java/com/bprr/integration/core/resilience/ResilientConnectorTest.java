package com.bprr.integration.core.resilience;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import org.junit.jupiter.api.Test;

import com.bprr.integration.core.definition.ConnectorDefinition;
import com.bprr.integration.core.definition.ConnectorDefinition.BulkheadDefinition;
import com.bprr.integration.core.definition.ConnectorDefinition.CircuitBreakerDefinition;
import com.bprr.integration.core.definition.ConnectorDefinition.RetryDefinition;
import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;
import com.bprr.integration.core.message.IntegrationMessage;
import com.bprr.integration.core.spi.DeliveryRequest;
import com.bprr.integration.core.spi.DeliveryResult;
import com.bprr.integration.core.spi.OutboundConnector;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

class ResilientConnectorTest {

    private static final RetryDefinition FAST_RETRY =
            new RetryDefinition(3, Duration.ofMillis(1), 1.0, Duration.ofMillis(5), Duration.ZERO);
    private static final CircuitBreakerDefinition NO_BREAKER =
            new CircuitBreakerDefinition(false, null, null, null, null, null);

    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final DeliveryRequest request = new DeliveryRequest(new IntegrationMessage("m", "c", null, null, null,
            null, "ch", null, Instant.now(), Map.of(), null), null, null, Map.of());

    private static OutboundConnector connector(Function<Integer, DeliveryResult> behaviour, AtomicInteger calls) {
        return new OutboundConnector() {
            @Override
            public String name() {
                return "test";
            }

            @Override
            public String type() {
                return "test";
            }

            @Override
            public DeliveryResult deliver(DeliveryRequest request) {
                return behaviour.apply(calls.incrementAndGet());
            }
        };
    }

    @Test
    void retriesTransientFailuresUntilSuccess() {
        var calls = new AtomicInteger();
        var resilient = new ResilientConnector(connector(n -> {
            if (n < 3) {
                throw new IntegrationException(ErrorCategory.TRANSIENT, "HTTP_503", "unavailable");
            }
            return DeliveryResult.of(null, Map.of("ok", true));
        }, calls), new ConnectorDefinition("test", true, null, FAST_RETRY, NO_BREAKER, null), meters);

        assertThat(resilient.deliver(request).metadata()).containsEntry("ok", true);
        assertThat(calls).hasValue(3);
        assertThat(meters.counter("integration.connector.retries", "connector", "test").count()).isEqualTo(2);
    }

    @Test
    void doesNotRetryPermanentFailures() {
        var calls = new AtomicInteger();
        var resilient = new ResilientConnector(connector(n -> {
            throw new IntegrationException(ErrorCategory.PERMANENT, "HTTP_400", "bad request");
        }, calls), new ConnectorDefinition("test", true, null, FAST_RETRY, NO_BREAKER, null), meters);

        assertThatThrownBy(() -> resilient.deliver(request))
                .isInstanceOfSatisfying(IntegrationException.class, e -> assertThat(e.code()).isEqualTo("HTTP_400"));
        assertThat(calls).hasValue(1);
    }

    @Test
    void exhaustedRetriesSurfaceLastClassifiedError() {
        var calls = new AtomicInteger();
        var resilient = new ResilientConnector(connector(n -> {
            throw new IntegrationException(ErrorCategory.TRANSIENT, "HTTP_TIMEOUT", "timeout " + n);
        }, calls), new ConnectorDefinition("test", true, null, FAST_RETRY, NO_BREAKER, null), meters);

        assertThatThrownBy(() -> resilient.deliver(request))
                .isInstanceOfSatisfying(IntegrationException.class, e -> {
                    assertThat(e.code()).isEqualTo("HTTP_TIMEOUT");
                    assertThat(e.getMessage()).isEqualTo("timeout 3");
                });
        assertThat(calls).hasValue(3);
    }

    @Test
    void unclassifiedExceptionsAreWrappedAsTransient() {
        var calls = new AtomicInteger();
        var resilient = new ResilientConnector(connector(n -> {
            throw new IllegalStateException("boom");
        }, calls), new ConnectorDefinition("test", true, null, new RetryDefinition(1, null, null, null, null),
                NO_BREAKER, null), meters);
        assertThatThrownBy(() -> resilient.deliver(request))
                .isInstanceOfSatisfying(IntegrationException.class,
                        e -> assertThat(e.category()).isEqualTo(ErrorCategory.TRANSIENT));
    }

    @Test
    void circuitOpensAfterTransientFailuresAndShortCircuits() {
        var calls = new AtomicInteger();
        var breaker = new CircuitBreakerDefinition(true, 50f, 4, 4, Duration.ofMinutes(1), 1);
        var resilient = new ResilientConnector(connector(n -> {
            throw new IntegrationException(ErrorCategory.TRANSIENT, "HTTP_503", "down");
        }, calls), new ConnectorDefinition("test", true, null, new RetryDefinition(1, null, null, null, null),
                breaker, null), meters);

        for (int i = 0; i < 4; i++) {
            assertThatThrownBy(() -> resilient.deliver(request)).isInstanceOf(IntegrationException.class);
        }
        assertThat(resilient.circuitState()).isEqualTo("OPEN");
        assertThatThrownBy(() -> resilient.deliver(request))
                .isInstanceOfSatisfying(IntegrationException.class, e -> {
                    assertThat(e.code()).isEqualTo("CIRCUIT_OPEN");
                    assertThat(e.retryable()).isFalse();
                });
        assertThat(calls).hasValue(4);
    }

    @Test
    void permanentFailuresDoNotOpenTheCircuit() {
        var calls = new AtomicInteger();
        var breaker = new CircuitBreakerDefinition(true, 50f, 4, 4, Duration.ofMinutes(1), 1);
        var resilient = new ResilientConnector(connector(n -> {
            throw new IntegrationException(ErrorCategory.VALIDATION, "HTTP_422", "invalid");
        }, calls), new ConnectorDefinition("test", true, null, FAST_RETRY, breaker, null), meters);
        for (int i = 0; i < 6; i++) {
            assertThatThrownBy(() -> resilient.deliver(request)).isInstanceOf(IntegrationException.class);
        }
        assertThat(resilient.circuitState()).isEqualTo("CLOSED");
    }

    @Test
    void bulkheadRejectsWhenSaturated() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var resilient = new ResilientConnector(connector(n -> {
            entered.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return DeliveryResult.of(null, Map.of());
        }, calls), new ConnectorDefinition("test", true, null, null, NO_BREAKER,
                new BulkheadDefinition(1, Duration.ofMillis(10))), meters);

        Thread busy = Thread.ofVirtual().start(() -> resilient.deliver(request));
        entered.await();
        assertThatThrownBy(() -> resilient.deliver(request))
                .isInstanceOfSatisfying(IntegrationException.class, e -> {
                    assertThat(e.category()).isEqualTo(ErrorCategory.THROTTLING);
                    assertThat(e.code()).isEqualTo("BULKHEAD_FULL");
                });
        release.countDown();
        busy.join();
    }
}
