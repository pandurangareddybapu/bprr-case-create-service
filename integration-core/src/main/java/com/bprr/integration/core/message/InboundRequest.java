package com.bprr.integration.core.message;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Raw input handed to the pipeline by any inbound adapter (REST, webhook, Kafka, file, replay...).
 *
 * @param channelId configured inbound channel the request arrived on
 * @param body      raw payload bytes (parsed by the pipeline so parse failures are handled uniformly)
 * @param headers   transport headers; keys are normalised to lower case
 * @param clientId  authenticated caller identity, when the transport provides one
 * @param transport short transport descriptor used for diagnostics (e.g. {@code rest}, {@code kafka:topic/0@42})
 */
public record InboundRequest(String channelId, byte[] body, Map<String, String> headers, String clientId,
                             String transport) {

    public InboundRequest {
        Objects.requireNonNull(channelId, "channelId");
        body = body == null ? new byte[0] : body;
        var normalised = new LinkedHashMap<String, String>();
        if (headers != null) {
            headers.forEach((k, v) -> {
                if (k != null && v != null) {
                    normalised.put(StandardHeaders.normalise(k), v);
                }
            });
        }
        headers = Map.copyOf(normalised);
    }

    public String header(String name) {
        return headers.get(StandardHeaders.normalise(name));
    }
}
