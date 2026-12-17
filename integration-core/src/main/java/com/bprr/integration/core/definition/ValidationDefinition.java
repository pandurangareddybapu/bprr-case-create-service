package com.bprr.integration.core.definition;

import java.util.List;

/**
 * @param schema          JSON Schema location ({@code classpath:}, {@code file:} or URL), optional
 * @param requiredHeaders header names that must be present (case-insensitive)
 * @param schemaVersions  accepted values of {@code x-schema-version}; empty accepts any (incl. absent)
 */
public record ValidationDefinition(String schema, List<String> requiredHeaders, List<String> schemaVersions) {

    public static final ValidationDefinition NONE = new ValidationDefinition(null, null, null);

    public ValidationDefinition {
        requiredHeaders = requiredHeaders == null ? List.of() : List.copyOf(requiredHeaders);
        schemaVersions = schemaVersions == null ? List.of() : List.copyOf(schemaVersions);
    }
}
