package com.bprr.integration.core.spi;

import tools.jackson.databind.JsonNode;

/**
 * Port for contract validation of payloads.
 */
public interface SchemaValidator {

    /**
     * @throws com.bprr.integration.core.error.IntegrationException with category VALIDATION listing violations
     */
    void validate(String schemaLocation, JsonNode payload);

    /** Loads and compiles the schema; throws {@link IllegalArgumentException} when missing or invalid. */
    void preload(String schemaLocation);
}
