package com.bprr.integration.core.error;

/**
 * Technical failure classification. Drives retry, circuit-breaker accounting, HTTP status mapping and alerting.
 * Categories are deliberately domain-neutral.
 */
public enum ErrorCategory {

    /** Payload failed schema / format / size validation. Never retried. */
    VALIDATION(false),
    /** Message contract problem: unparseable payload, missing mandatory envelope data, unsupported version. */
    CONTRACT(false),
    /** No channel / route / target could be resolved for the message. */
    ROUTING(false),
    /** Caller or downstream credentials rejected. */
    AUTHENTICATION(false),
    /** Caller not permitted to use the channel, or downstream refused the operation. */
    AUTHORIZATION(false),
    /** Downstream rejected the request in a way a retry will not fix (e.g. HTTP 4xx). */
    PERMANENT(false),
    /** Timeouts, connection failures, 5xx, broker unavailability, open circuit. */
    TRANSIENT(true),
    /** Downstream asked us to slow down (HTTP 429) or local bulkhead is saturated. */
    THROTTLING(true);

    private final boolean retryable;

    ErrorCategory(boolean retryable) {
        this.retryable = retryable;
    }

    public boolean retryable() {
        return retryable;
    }
}
