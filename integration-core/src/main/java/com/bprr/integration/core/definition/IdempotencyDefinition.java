package com.bprr.integration.core.definition;

import java.time.Duration;

/**
 * @param enabled       whether duplicate detection is applied
 * @param keyExpression expression producing the idempotency key, e.g. {@code headers['idempotency-key'] ?: payload.requestId}
 * @param ttl           how long a key is remembered
 */
public record IdempotencyDefinition(Boolean enabled, String keyExpression, Duration ttl) {

    public static final IdempotencyDefinition DISABLED = new IdempotencyDefinition(false, null, null);
    public static final String DEFAULT_KEY_EXPRESSION = "headers['idempotency-key'] ?: headers['x-message-id']";

    public IdempotencyDefinition {
        enabled = enabled != null && enabled;
        keyExpression = keyExpression == null || keyExpression.isBlank() ? DEFAULT_KEY_EXPRESSION : keyExpression;
        ttl = ttl == null ? Duration.ofDays(1) : ttl;
    }

    public boolean isEnabled() {
        return enabled;
    }
}
