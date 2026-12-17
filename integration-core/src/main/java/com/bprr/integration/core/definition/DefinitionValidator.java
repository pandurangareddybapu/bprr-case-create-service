package com.bprr.integration.core.definition;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.bprr.integration.core.spi.ExpressionEngine;
import com.bprr.integration.core.spi.SchemaValidator;

/**
 * Validates the whole configuration at start-up so a bad configuration change fails the deployment instead of
 * failing messages at runtime. All problems are reported at once.
 */
public final class DefinitionValidator {

    private final ExpressionEngine expressions;
    private final SchemaValidator schemas;

    public DefinitionValidator(ExpressionEngine expressions, SchemaValidator schemas) {
        this.expressions = expressions;
        this.schemas = schemas;
    }

    public List<String> validate(IntegrationDefinitions defs, Set<String> inboundTypes, Set<String> connectorTypes) {
        List<String> problems = new ArrayList<>();
        defs.connectors().forEach((id, c) -> {
            if (c.type() == null || !connectorTypes.contains(c.type())) {
                problems.add("connectors." + id + ".type '" + c.type() + "' is not one of " + connectorTypes);
            }
        });
        defs.channels().forEach((id, ch) -> {
            String p = "channels." + id;
            if (ch.type() == null || !inboundTypes.contains(ch.type())) {
                problems.add(p + ".type '" + ch.type() + "' is not one of " + inboundTypes);
            }
            if ((ch.route() == null || ch.route().isBlank()) && ch.routes().isEmpty()) {
                problems.add(p + " defines neither 'route' nor 'routes'");
            }
            if (ch.route() != null && !ch.route().isBlank() && !defs.routes().containsKey(ch.route())) {
                problems.add(p + ".route references unknown route '" + ch.route() + "'");
            }
            for (int i = 0; i < ch.routes().size(); i++) {
                var rule = ch.routes().get(i);
                if (!defs.routes().containsKey(rule.route())) {
                    problems.add(p + ".routes[" + i + "].route references unknown route '" + rule.route() + "'");
                }
                expression(problems, p + ".routes[" + i + "].when", rule.when());
            }
        });
        defs.routes().forEach((id, r) -> validateRoute(problems, defs, "routes." + id, r));
        return problems;
    }

    private void validateRoute(List<String> problems, IntegrationDefinitions defs, String p, RouteDefinition r) {
        if (r.validation().schema() != null && !r.validation().schema().isBlank()) {
            try {
                schemas.preload(r.validation().schema());
            } catch (RuntimeException e) {
                problems.add(p + ".validation.schema: " + e.getMessage());
            }
        }
        if (r.idempotency().isEnabled()) {
            expression(problems, p + ".idempotency.key-expression", r.idempotency().keyExpression());
        }
        transform(problems, p + ".transform", r.transform());
        if (r.targets().isEmpty() && !r.reply().isEnabled()) {
            problems.add(p + " has no targets and no reply: it would do nothing");
        }
        for (int i = 0; i < r.targets().size(); i++) {
            var t = r.targets().get(i);
            String tp = p + ".targets[" + i + "]";
            connector(problems, defs, tp + ".connector", t.connector(), true);
            expression(problems, tp + ".when", t.when());
            expression(problems, tp + ".destination-expression", t.destinationExpression());
            transform(problems, tp + ".transform", t.transform());
            headers(problems, tp + ".headers", t.headers());
        }
        var reply = r.reply();
        if (reply.isEnabled()) {
            connector(problems, defs, p + ".reply.connector", reply.connector(), false);
            expression(problems, p + ".reply.destination-expression", reply.destinationExpression());
            transform(problems, p + ".reply.success", reply.success());
            transform(problems, p + ".reply.error", reply.error());
            headers(problems, p + ".reply.headers", reply.headers());
        }
        if (r.deadLetter() != null) {
            connector(problems, defs, p + ".dead-letter.connector", r.deadLetter().connector(), true);
        }
    }

    private void connector(List<String> problems, IntegrationDefinitions defs, String path, String id,
                           boolean required) {
        if (id == null || id.isBlank()) {
            if (required) {
                problems.add(path + " is required");
            }
            return;
        }
        var def = defs.connectors().get(id);
        if (def == null) {
            problems.add(path + " references unknown connector '" + id + "'");
        } else if (!def.isEnabled()) {
            problems.add(path + " references disabled connector '" + id + "'");
        }
    }

    private void transform(List<String> problems, String path, TransformDefinition t) {
        if (t == null) {
            return;
        }
        expression(problems, path + ".base", t.base());
        t.fields().forEach((field, expr) -> {
            if (expr == null || expr.isBlank()) {
                problems.add(path + ".fields[" + field + "] has no expression");
            } else {
                expression(problems, path + ".fields[" + field + "]", expr);
            }
        });
    }

    private void headers(List<String> problems, String path, Map<String, String> headers) {
        headers.forEach((name, expr) -> expression(problems, path + "[" + name + "]", expr));
    }

    private void expression(List<String> problems, String path, String expression) {
        if (expression == null || expression.isBlank()) {
            return;
        }
        try {
            expressions.validate(expression);
        } catch (RuntimeException e) {
            problems.add(path + ": invalid expression '" + expression + "': " + e.getMessage());
        }
    }
}
