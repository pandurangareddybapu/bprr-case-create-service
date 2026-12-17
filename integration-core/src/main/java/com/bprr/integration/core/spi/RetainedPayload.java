package com.bprr.integration.core.spi;

import java.util.Map;

/** Original inbound request kept for controlled replay (only when the route enables payload retention). */
public record RetainedPayload(Map<String, String> headers, byte[] body) {

    public RetainedPayload {
        headers = headers == null ? Map.of() : Map.copyOf(headers);
        body = body == null ? new byte[0] : body.clone();
    }

    @Override
    public byte[] body() {
        return body.clone();
    }
}
