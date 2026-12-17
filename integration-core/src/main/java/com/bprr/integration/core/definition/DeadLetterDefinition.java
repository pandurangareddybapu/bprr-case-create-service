package com.bprr.integration.core.definition;

/**
 * Where failed messages are parked for inspection and replay. The original payload is sent unchanged with error
 * headers ({@code x-error-category}, {@code x-error-code}, {@code x-error-message}).
 */
public record DeadLetterDefinition(String connector, String destination) {
}
