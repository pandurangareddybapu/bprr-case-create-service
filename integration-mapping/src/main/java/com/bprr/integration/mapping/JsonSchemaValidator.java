package com.bprr.integration.mapping;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.core.io.DefaultResourceLoader;
import org.springframework.core.io.ResourceLoader;

import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;
import com.bprr.integration.core.spi.SchemaValidator;
import com.networknt.schema.Error;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;

import tools.jackson.databind.JsonNode;

/**
 * JSON Schema validation (draft 2020-12 by default; a schema's {@code $schema} keyword selects another draft).
 * Schemas are referenced by location ({@code classpath:}, {@code file:}) so new contracts can be mounted as
 * configuration without rebuilding the service. Compiled schemas are cached.
 */
public final class JsonSchemaValidator implements SchemaValidator {

    private static final int MAX_REPORTED_VIOLATIONS = 20;

    private final SchemaRegistry registry = SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12);
    private final Map<String, Schema> cache = new ConcurrentHashMap<>();
    private final ResourceLoader resourceLoader;

    public JsonSchemaValidator() {
        this(new DefaultResourceLoader());
    }

    public JsonSchemaValidator(ResourceLoader resourceLoader) {
        this.resourceLoader = resourceLoader;
    }

    @Override
    public void validate(String schemaLocation, JsonNode payload) {
        Schema schema = load(schemaLocation);
        List<Error> errors = schema.validate(payload);
        if (!errors.isEmpty()) {
            List<String> details = errors.stream().limit(MAX_REPORTED_VIOLATIONS).map(Error::toString).toList();
            throw new IntegrationException(ErrorCategory.VALIDATION, "SCHEMA_VALIDATION_FAILED",
                    "Payload violates schema " + schemaLocation + " (" + errors.size() + " violation(s))", details);
        }
    }

    @Override
    public void preload(String schemaLocation) {
        load(schemaLocation);
    }

    private Schema load(String location) {
        return cache.computeIfAbsent(location, this::compile);
    }

    private Schema compile(String location) {
        var resource = resourceLoader.getResource(location);
        if (!resource.exists()) {
            throw new IllegalArgumentException("Schema not found: " + location);
        }
        try (InputStream in = resource.getInputStream()) {
            return registry.getSchema(in);
        } catch (IOException e) {
            throw new IllegalArgumentException("Cannot read schema " + location + ": " + e.getMessage(), e);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("Invalid schema " + location + ": " + e.getMessage(), e);
        }
    }
}
