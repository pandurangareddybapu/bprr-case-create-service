package com.bprr.integration.core.spi;

import com.bprr.integration.core.definition.TransformDefinition;

import tools.jackson.databind.JsonNode;

/**
 * Port for evaluating configuration expressions (routing conditions, keys, destinations, mappings).
 */
public interface ExpressionEngine {

    Object evaluate(String expression, ExpressionScope scope);

    /** Evaluates a condition. A {@code null}/blank condition is {@code true}. */
    boolean matches(String condition, ExpressionScope scope);

    /** Evaluates an expression and renders the result as a string ({@code null} stays {@code null}). */
    default String evaluateString(String expression, ExpressionScope scope) {
        Object value = evaluate(expression, scope);
        return value == null ? null : value.toString();
    }

    /**
     * Applies a transform. When the definition is {@code null} or empty, {@code fallback} is returned unchanged.
     */
    JsonNode transform(TransformDefinition definition, ExpressionScope scope, JsonNode fallback);

    /** Parses an expression, throwing {@link IllegalArgumentException} with a readable message when invalid. */
    void validate(String expression);
}
