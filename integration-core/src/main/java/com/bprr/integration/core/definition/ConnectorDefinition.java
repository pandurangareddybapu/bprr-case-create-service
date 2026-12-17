package com.bprr.integration.core.definition;

import java.time.Duration;

/**
 * Common connector settings. Protocol specific settings live in a sub-section named after the type
 * (e.g. {@code integration.connectors.<id>.http}) and are bound by the connector factory.
 */
public record ConnectorDefinition(String type, Boolean enabled, String description, RetryDefinition retry,
                                  CircuitBreakerDefinition circuitBreaker, BulkheadDefinition bulkhead) {

    public ConnectorDefinition {
        enabled = enabled == null || enabled;
        retry = retry == null ? RetryDefinition.DEFAULT : retry;
        circuitBreaker = circuitBreaker == null ? CircuitBreakerDefinition.DEFAULT : circuitBreaker;
        bulkhead = bulkhead == null ? BulkheadDefinition.UNLIMITED : bulkhead;
    }

    public boolean isEnabled() {
        return enabled;
    }

    /**
     * Bounded retry of transient failures with exponential back-off and jitter.
     *
     * @param maxAttempts total attempts including the first one ({@code 1} disables retry)
     */
    public record RetryDefinition(Integer maxAttempts, Duration initialDelay, Double multiplier, Duration maxDelay,
                                  Duration jitter) {

        public static final RetryDefinition DEFAULT = new RetryDefinition(null, null, null, null, null);

        public RetryDefinition {
            maxAttempts = maxAttempts == null ? 3 : Math.max(1, maxAttempts);
            initialDelay = initialDelay == null ? Duration.ofMillis(200) : initialDelay;
            multiplier = multiplier == null ? 2.0 : multiplier;
            maxDelay = maxDelay == null ? Duration.ofSeconds(5) : maxDelay;
            jitter = jitter == null ? Duration.ofMillis(50) : jitter;
        }
    }

    public record CircuitBreakerDefinition(Boolean enabled, Float failureRateThreshold, Integer slidingWindowSize,
                                           Integer minimumNumberOfCalls, Duration waitDurationInOpenState,
                                           Integer permittedCallsInHalfOpenState) {

        public static final CircuitBreakerDefinition DEFAULT =
                new CircuitBreakerDefinition(null, null, null, null, null, null);

        public CircuitBreakerDefinition {
            enabled = enabled == null || enabled;
            failureRateThreshold = failureRateThreshold == null ? 50f : failureRateThreshold;
            slidingWindowSize = slidingWindowSize == null ? 20 : slidingWindowSize;
            minimumNumberOfCalls = minimumNumberOfCalls == null ? 10 : minimumNumberOfCalls;
            waitDurationInOpenState = waitDurationInOpenState == null ? Duration.ofSeconds(30) : waitDurationInOpenState;
            permittedCallsInHalfOpenState = permittedCallsInHalfOpenState == null ? 3 : permittedCallsInHalfOpenState;
        }

        public boolean isEnabled() {
            return enabled;
        }
    }

    /**
     * @param maxConcurrentCalls {@code 0} = unlimited
     * @param maxWait            how long a call waits for a free slot before failing with THROTTLING
     */
    public record BulkheadDefinition(Integer maxConcurrentCalls, Duration maxWait) {

        public static final BulkheadDefinition UNLIMITED = new BulkheadDefinition(0, null);

        public BulkheadDefinition {
            maxConcurrentCalls = maxConcurrentCalls == null ? 0 : Math.max(0, maxConcurrentCalls);
            maxWait = maxWait == null ? Duration.ofSeconds(1) : maxWait;
        }
    }
}
