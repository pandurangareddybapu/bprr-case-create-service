package com.bprr.integration.mapping;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.bprr.integration.core.definition.TransformDefinition;
import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;
import com.bprr.integration.core.message.IntegrationMessage;
import com.bprr.integration.core.spi.ExpressionScope;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class SpelExpressionEngineTest {

    private final JsonMapper mapper = JsonMapper.builder().build();
    private final Clock clock = Clock.fixed(Instant.parse("2026-01-02T03:04:05Z"), ZoneOffset.UTC);
    private final SpelExpressionEngine engine = new SpelExpressionEngine(mapper, clock);

    private ExpressionScope scope(String json, Map<String, String> headers) {
        JsonNode payload = mapper.readTree(json);
        var message = new IntegrationMessage("m-1", "c-1", null, "Type", "1", "app-a", "ch", "client",
                clock.instant(), headers, payload);
        return ExpressionScope.of(message, "route-1");
    }

    @Test
    void evaluatesPayloadHeadersAndEnvelope() {
        var scope = scope("{\"customer\":{\"id\":\"42\"},\"items\":[{\"sku\":\"A\"}]}",
                Map.of("idempotency-key", "k-1"));
        assertThat(engine.evaluate("payload.customer.id", scope)).isEqualTo("42");
        assertThat(engine.evaluate("payload.items[0].sku", scope)).isEqualTo("A");
        assertThat(engine.evaluate("headers['idempotency-key']", scope)).isEqualTo("k-1");
        assertThat(engine.evaluate("message.correlationId", scope)).isEqualTo("c-1");
        assertThat(engine.evaluate("route", scope)).isEqualTo("route-1");
    }

    @Test
    void missingFieldsAreNullAndSupportDefaults() {
        var scope = scope("{\"a\":1}", Map.of());
        assertThat(engine.evaluate("payload.missing", scope)).isNull();
        assertThat(engine.evaluate("payload.missing ?: 'default'", scope)).isEqualTo("default");
        assertThat(engine.evaluate("payload.missing?.nested", scope)).isNull();
        assertThat(engine.evaluate("headers['absent'] ?: payload.a", scope)).isEqualTo(1);
    }

    @Test
    void conditions() {
        var scope = scope("{\"priority\":\"HIGH\",\"amount\":10}", Map.of());
        assertThat(engine.matches(null, scope)).isTrue();
        assertThat(engine.matches("payload.priority == 'HIGH'", scope)).isTrue();
        assertThat(engine.matches("payload.amount > 100", scope)).isFalse();
        assertThat(engine.matches("payload.unknown == 'X'", scope)).isFalse();
        assertThatThrownBy(() -> engine.matches("payload.amount", scope))
                .isInstanceOf(IntegrationException.class);
    }

    @Test
    void functionsAreAvailable() {
        var scope = scope("{}", Map.of());
        assertThat(engine.evaluate("#now()", scope)).isEqualTo("2026-01-02T03:04:05Z");
        assertThat(engine.evaluate("#today()", scope)).isEqualTo("2026-01-02");
        assertThat((String) engine.evaluate("#uuid()", scope)).hasSize(36);
        assertThat(engine.evaluate("#mask('1234567890', 4)", scope)).isEqualTo("******7890");
        assertThat(engine.evaluate("#sha256('a')", scope)).asString().hasSize(64);
        assertThat(engine.evaluate("'abc'.toUpperCase()", scope)).isEqualTo("ABC");
    }

    @Test
    void restrictedContextBlocksTypeReferencesAndConstructors() {
        var scope = scope("{}", Map.of());
        assertThatThrownBy(() -> engine.evaluate("T(java.lang.Runtime).getRuntime()", scope))
                .isInstanceOf(IntegrationException.class);
        assertThatThrownBy(() -> engine.evaluate("new java.io.File('/')", scope))
                .isInstanceOf(IntegrationException.class);
        assertThatThrownBy(() -> engine.evaluate("payload.x = 1", scope.withBody(null)))
                .isInstanceOf(IntegrationException.class);
    }

    @Test
    void transformBuildsNestedDocumentsInOrder() {
        var scope = scope("{\"requestId\":\"r-1\",\"title\":\"T\",\"secret\":\"s\"}", Map.of());
        var fields = new LinkedHashMap<String, String>();
        fields.put("reference", "payload.requestId");
        fields.put("meta.correlation", "message.correlationId");
        fields.put("meta.constant", "'X'");
        fields.put("absent", "payload.nothing");
        var result = engine.transform(new TransformDefinition("payload", fields, List.of("secret", "requestId")),
                scope, null);
        assertThat(result.toString()).isEqualTo(
                "{\"title\":\"T\",\"reference\":\"r-1\",\"meta\":{\"correlation\":\"c-1\",\"constant\":\"X\"}}");
    }

    @Test
    void transformCanUseResponseAndError() {
        var scope = scope("{\"requestId\":\"r-1\"}", Map.of())
                .withResponse(mapper.readTree("{\"id\":\"case-9\"}"))
                .withError(Map.of("code", "E1"));
        var result = engine.transform(new TransformDefinition(null,
                Map.of("caseId", "response.id", "code", "error.code"), null), scope, null);
        assertThat(result.get("caseId").asString()).isEqualTo("case-9");
        assertThat(result.get("code").asString()).isEqualTo("E1");
    }

    @Test
    void emptyTransformReturnsFallback() {
        var scope = scope("{\"a\":1}", Map.of());
        JsonNode fallback = mapper.readTree("{\"b\":2}");
        assertThat(engine.transform(null, scope, fallback)).isSameAs(fallback);
        assertThat(engine.transform(new TransformDefinition(null, null, null), scope, fallback)).isSameAs(fallback);
    }

    @Test
    void invalidExpressionsAreReportedByValidate() {
        assertThatThrownBy(() -> engine.validate("payload.(")).isInstanceOf(IllegalArgumentException.class);
        engine.validate("payload.a == 'b'");
    }

    @Test
    void evaluationFailuresAreContractErrors() {
        var scope = scope("{\"a\":\"text\"}", Map.of());
        assertThatThrownBy(() -> engine.evaluate("payload.a.unknownMethod()", scope))
                .isInstanceOfSatisfying(IntegrationException.class,
                        e -> assertThat(e.category()).isEqualTo(ErrorCategory.CONTRACT));
    }
}
