package com.bprr.integration.mapping;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;

import tools.jackson.databind.json.JsonMapper;

class JsonSchemaValidatorTest {

    private final JsonMapper mapper = JsonMapper.builder().build();
    private final JsonSchemaValidator validator = new JsonSchemaValidator();

    @Test
    void acceptsValidPayload() {
        assertThatCode(() -> validator.validate("classpath:schemas/sample.json",
                mapper.readTree("{\"id\":\"1\",\"amount\":5}"))).doesNotThrowAnyException();
    }

    @Test
    void reportsAllViolations() {
        assertThatThrownBy(() -> validator.validate("classpath:schemas/sample.json",
                mapper.readTree("{\"amount\":-1}")))
                .isInstanceOfSatisfying(IntegrationException.class, e -> {
                    assertThat(e.category()).isEqualTo(ErrorCategory.VALIDATION);
                    assertThat(e.code()).isEqualTo("SCHEMA_VALIDATION_FAILED");
                    assertThat(e.details()).hasSize(2);
                });
    }

    @Test
    void missingSchemaFailsPreload() {
        assertThatThrownBy(() -> validator.preload("classpath:schemas/does-not-exist.json"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Schema not found");
    }
}
