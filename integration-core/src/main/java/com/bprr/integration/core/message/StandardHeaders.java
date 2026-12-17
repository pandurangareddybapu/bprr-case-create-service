package com.bprr.integration.core.message;

import java.util.Locale;

/**
 * Canonical, transport-neutral header names carried in the {@link IntegrationMessage} envelope.
 * <p>
 * All header keys inside the envelope are normalised to lower case so expressions can reference them reliably
 * regardless of the transport (HTTP headers are case-insensitive, Kafka headers are not).
 */
public final class StandardHeaders {

    public static final String MESSAGE_ID = "x-message-id";
    public static final String CORRELATION_ID = "x-correlation-id";
    public static final String CAUSATION_ID = "x-causation-id";
    public static final String MESSAGE_TYPE = "x-message-type";
    public static final String SCHEMA_VERSION = "x-schema-version";
    public static final String SOURCE = "x-source";
    public static final String REPLY_TO = "x-reply-to";
    public static final String IDEMPOTENCY_KEY = "idempotency-key";
    public static final String ERROR_CATEGORY = "x-error-category";
    public static final String ERROR_CODE = "x-error-code";
    public static final String ERROR_MESSAGE = "x-error-message";
    public static final String ROUTE = "x-integration-route";
    public static final String CHANNEL = "x-integration-channel";

    /** Spring for Apache Kafka request/reply headers ({@code ReplyingKafkaTemplate}). */
    public static final String KAFKA_REPLY_TOPIC = "kafka_replytopic";
    public static final String KAFKA_CORRELATION_ID = "kafka_correlationid";

    /** Prefix used for header values that are not valid UTF-8 text (e.g. binary Kafka correlation ids). */
    public static final String BINARY_PREFIX = "b64:";

    private StandardHeaders() {
    }

    public static String normalise(String name) {
        return name == null ? null : name.trim().toLowerCase(Locale.ROOT);
    }
}
