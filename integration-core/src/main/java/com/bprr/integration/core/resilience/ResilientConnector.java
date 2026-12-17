package com.bprr.integration.core.resilience;

import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.retry.RetryException;
import org.springframework.core.retry.RetryListener;
import org.springframework.core.retry.RetryPolicy;
import org.springframework.core.retry.RetryState;
import org.springframework.core.retry.RetryTemplate;
import org.springframework.core.retry.Retryable;

import com.bprr.integration.core.definition.ConnectorDefinition;
import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;
import com.bprr.integration.core.spi.DeliveryRequest;
import com.bprr.integration.core.spi.DeliveryResult;
import com.bprr.integration.core.spi.OutboundConnector;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

/**
 * Decorates a connector with bulkhead, circuit breaker and bounded retry (exponential back-off with jitter).
 * Only failures classified as retryable are retried and counted by the circuit breaker, so a flood of invalid
 * requests cannot open the circuit of a healthy dependency.
 */
public final class ResilientConnector implements OutboundConnector {

    private static final Logger log = LoggerFactory.getLogger(ResilientConnector.class);

    private final OutboundConnector delegate;
    private final ConnectorDefinition definition;
    private final RetryTemplate retryTemplate;
    private final CircuitBreaker circuitBreaker;
    private final Semaphore bulkhead;
    private final MeterRegistry meterRegistry;
    private final Counter retries;

    public ResilientConnector(OutboundConnector delegate, ConnectorDefinition definition, MeterRegistry meterRegistry) {
        this.delegate = delegate;
        this.definition = definition;
        this.meterRegistry = meterRegistry;
        this.retries = Counter.builder("integration.connector.retries")
                .description("Retry attempts of outbound deliveries")
                .tag("connector", delegate.name())
                .register(meterRegistry);
        this.retryTemplate = buildRetryTemplate(definition.retry());
        this.circuitBreaker = definition.circuitBreaker().isEnabled() ? buildCircuitBreaker(definition) : null;
        int permits = definition.bulkhead().maxConcurrentCalls();
        this.bulkhead = permits > 0 ? new Semaphore(permits, true) : null;
    }

    private RetryTemplate buildRetryTemplate(ConnectorDefinition.RetryDefinition retry) {
        if (retry.maxAttempts() <= 1) {
            return null;
        }
        var policy = RetryPolicy.builder()
                .maxRetries(retry.maxAttempts() - 1L)
                .delay(retry.initialDelay())
                .multiplier(retry.multiplier())
                .maxDelay(retry.maxDelay())
                .jitter(retry.jitter())
                .predicate(ResilientConnector::isRetryable)
                .build();
        var template = new RetryTemplate(policy);
        template.setRetryListener(new RetryListener() {
            @Override
            public void beforeRetry(RetryPolicy retryPolicy, Retryable<?> retryable, RetryState retryState) {
                retries.increment();
                log.warn("Retrying delivery via connector '{}' (retry {})", delegate.name(),
                        retryState.getRetryCount());
            }
        });
        return template;
    }

    private CircuitBreaker buildCircuitBreaker(ConnectorDefinition def) {
        var cb = def.circuitBreaker();
        var config = CircuitBreakerConfig.custom()
                .failureRateThreshold(cb.failureRateThreshold())
                .slidingWindowSize(cb.slidingWindowSize())
                .minimumNumberOfCalls(cb.minimumNumberOfCalls())
                .waitDurationInOpenState(cb.waitDurationInOpenState())
                .permittedNumberOfCallsInHalfOpenState(cb.permittedCallsInHalfOpenState())
                .automaticTransitionFromOpenToHalfOpenEnabled(true)
                .recordException(ResilientConnector::isRetryable)
                .build();
        var breaker = CircuitBreaker.of(delegate.name(), config);
        breaker.getEventPublisher().onStateTransition(event ->
                log.warn("Circuit breaker of connector '{}' changed state: {}", delegate.name(),
                        event.getStateTransition()));
        return breaker;
    }

    static boolean isRetryable(Throwable t) {
        return t instanceof IntegrationException ie ? ie.retryable() : !(t instanceof Error);
    }

    @Override
    public String name() {
        return delegate.name();
    }

    @Override
    public String type() {
        return delegate.type();
    }

    public ConnectorDefinition definition() {
        return definition;
    }

    /** Circuit breaker state for health/ops views ({@code DISABLED} when not configured). */
    public String circuitState() {
        return circuitBreaker == null ? "DISABLED" : circuitBreaker.getState().name();
    }

    @Override
    public DeliveryResult deliver(DeliveryRequest request) {
        acquireBulkhead();
        Timer.Sample sample = Timer.start(meterRegistry);
        String outcome = "success";
        try {
            return retryTemplate == null ? attempt(request) : withRetry(request);
        } catch (IntegrationException e) {
            outcome = e.category().name().toLowerCase(java.util.Locale.ROOT);
            throw e;
        } finally {
            sample.stop(Timer.builder("integration.connector.calls")
                    .description("Outbound deliveries including retries")
                    .tag("connector", delegate.name())
                    .tag("type", delegate.type())
                    .tag("outcome", outcome)
                    .register(meterRegistry));
            if (bulkhead != null) {
                bulkhead.release();
            }
        }
    }

    private DeliveryResult withRetry(DeliveryRequest request) {
        try {
            return retryTemplate.execute(new Retryable<>() {
                @Override
                public DeliveryResult execute() {
                    return attempt(request);
                }

                @Override
                public String getName() {
                    return "deliver:" + delegate.name();
                }
            });
        } catch (RetryException e) {
            throw IntegrationException.wrap(e.getLastException() != null ? e.getLastException() : e.getCause());
        }
    }

    private DeliveryResult attempt(DeliveryRequest request) {
        try {
            if (circuitBreaker == null) {
                return delegate.deliver(request);
            }
            return circuitBreaker.executeSupplier(() -> delegate.deliver(request));
        } catch (CallNotPermittedException e) {
            throw IntegrationException.nonRetryable(ErrorCategory.TRANSIENT, "CIRCUIT_OPEN",
                    "Circuit breaker of connector '" + delegate.name() + "' is open", e);
        } catch (RuntimeException e) {
            throw IntegrationException.wrap(e);
        }
    }

    private void acquireBulkhead() {
        if (bulkhead == null) {
            return;
        }
        try {
            if (!bulkhead.tryAcquire(definition.bulkhead().maxWait().toMillis(), TimeUnit.MILLISECONDS)) {
                throw IntegrationException.nonRetryable(ErrorCategory.THROTTLING, "BULKHEAD_FULL",
                        "Connector '" + delegate.name() + "' reached its concurrency limit", null);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IntegrationException(ErrorCategory.TRANSIENT, "INTERRUPTED", "Interrupted waiting for bulkhead");
        }
    }
}
