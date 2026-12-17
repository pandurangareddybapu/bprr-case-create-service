package com.bprr.integration.mapping;

import java.lang.reflect.Method;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.expression.EvaluationException;
import org.springframework.expression.Expression;
import org.springframework.expression.ParseException;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.expression.spel.support.DataBindingPropertyAccessor;
import org.springframework.expression.spel.support.SimpleEvaluationContext;

import com.bprr.integration.core.definition.TransformDefinition;
import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;
import com.bprr.integration.core.spi.ExpressionEngine;
import com.bprr.integration.core.spi.ExpressionScope;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * {@link ExpressionEngine} backed by Spring Expression Language in a restricted
 * {@link SimpleEvaluationContext}: no type references, constructors or bean references, read-only data access, so
 * configuration expressions cannot execute arbitrary code.
 * <p>
 * JSON documents are exposed as plain maps/lists: {@code payload.customer.id}, {@code payload.items[0]},
 * {@code headers['x-correlation-id']}, {@code message.correlationId}, {@code response.id}, {@code error.code}.
 */
public final class SpelExpressionEngine implements ExpressionEngine {

    private final SpelExpressionParser parser = new SpelExpressionParser();
    private final Map<String, Expression> cache = new ConcurrentHashMap<>();
    private final Map<String, Method> functions = ExpressionFunctions.all();
    private final ObjectMapper objectMapper;

    public SpelExpressionEngine(ObjectMapper objectMapper, Clock clock) {
        this.objectMapper = objectMapper;
        ExpressionFunctions.useClock(clock);
    }

    @Override
    public Object evaluate(String expression, ExpressionScope scope) {
        return evaluate(expression, context(scope));
    }

    @Override
    public boolean matches(String condition, ExpressionScope scope) {
        if (condition == null || condition.isBlank()) {
            return true;
        }
        return Boolean.TRUE.equals(toBoolean(evaluate(condition, context(scope)), condition));
    }

    @Override
    public JsonNode transform(TransformDefinition definition, ExpressionScope scope, JsonNode fallback) {
        if (definition == null || definition.isEmpty()) {
            return fallback;
        }
        SimpleEvaluationContext context = context(scope);
        JsonNode base = definition.base() == null || definition.base().isBlank()
                ? objectMapper.createObjectNode()
                : toNode(evaluate(definition.base(), context));
        if (!definition.fields().isEmpty() || !definition.remove().isEmpty()) {
            if (base == null || base.isNull()) {
                base = objectMapper.createObjectNode();
            }
            if (!(base instanceof ObjectNode)) {
                throw new IntegrationException(ErrorCategory.CONTRACT, "MAPPING_FAILED",
                        "Transform base must be a JSON object when fields are mapped");
            }
        }
        if (base == null) {
            return null;
        }
        JsonNode result = base.deepCopy();
        if (result instanceof ObjectNode out) {
            for (var field : definition.fields().entrySet()) {
                Object value = evaluate(field.getValue(), context);
                if (value != null) {
                    JsonPaths.set(out, field.getKey(), toNode(value));
                }
            }
            definition.remove().forEach(path -> JsonPaths.remove(out, path));
        }
        return result;
    }

    @Override
    public void validate(String expression) {
        try {
            parser.parseExpression(expression);
        } catch (ParseException e) {
            throw new IllegalArgumentException(e.getSimpleMessage(), e);
        }
    }

    private Object evaluate(String expression, SimpleEvaluationContext context) {
        try {
            return cache.computeIfAbsent(expression, parser::parseExpression).getValue(context);
        } catch (ParseException e) {
            throw new IntegrationException(ErrorCategory.CONTRACT, "INVALID_EXPRESSION",
                    "Invalid expression '" + expression + "': " + e.getSimpleMessage());
        } catch (EvaluationException e) {
            throw new IntegrationException(ErrorCategory.CONTRACT, "EXPRESSION_FAILED",
                    "Expression '" + expression + "' failed: " + e.getMessage());
        }
    }

    private SimpleEvaluationContext context(ExpressionScope scope) {
        var root = new LinkedHashMap<String, Object>();
        root.put("payload", toJava(scope.message().payload()));
        root.put("body", toJava(scope.body()));
        root.put("response", toJava(scope.response()));
        root.put("headers", scope.message().headers());
        root.put("message", scope.messageFields());
        root.put("error", scope.error());
        root.put("route", scope.route());
        root.put("channel", scope.message().channelId());
        var context = SimpleEvaluationContext
                .forPropertyAccessors(new LenientMapAccessor(), DataBindingPropertyAccessor.forReadOnlyAccess())
                .withInstanceMethods()
                .withRootObject(root)
                .build();
        functions.forEach(context::setVariable);
        return context;
    }

    private Object toJava(JsonNode node) {
        if (node == null || node.isNull() || node.isMissingNode()) {
            return null;
        }
        return objectMapper.treeToValue(node, Object.class);
    }

    private JsonNode toNode(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof JsonNode node) {
            return node;
        }
        return objectMapper.valueToTree(value);
    }

    private static Boolean toBoolean(Object value, String condition) {
        if (value == null) {
            return false;
        }
        if (value instanceof Boolean b) {
            return b;
        }
        throw new IntegrationException(ErrorCategory.CONTRACT, "EXPRESSION_FAILED",
                "Condition '" + condition + "' did not evaluate to a boolean");
    }
}
