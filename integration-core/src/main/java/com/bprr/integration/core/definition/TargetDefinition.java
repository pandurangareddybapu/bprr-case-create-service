package com.bprr.integration.core.definition;

import java.util.Map;

/**
 * A delivery to an outbound connector.
 *
 * @param name                  logical name (diagnostics); defaults to the connector name
 * @param connector             connector id
 * @param when                  optional condition; the target is skipped when it evaluates to false
 * @param destination           literal destination (topic, path, queue...) interpreted by the connector
 * @param destinationExpression expression computing the destination (takes precedence over {@code destination})
 * @param transform             optional target-specific transform applied to the route body
 * @param headers               header name to expression, added to the outbound message
 * @param captureResponse       whether the response becomes {@code response} for the reply step (default true)
 */
public record TargetDefinition(String name, String connector, String when, String destination,
                               String destinationExpression, TransformDefinition transform,
                               Map<String, String> headers, Boolean captureResponse) {

    public TargetDefinition {
        name = name == null || name.isBlank() ? connector : name;
        headers = headers == null ? Map.of() : Map.copyOf(headers);
        captureResponse = captureResponse == null || captureResponse;
    }

    public boolean isCaptureResponse() {
        return captureResponse;
    }
}
