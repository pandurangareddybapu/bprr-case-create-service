package com.bprr.integration.api.inbound;

/**
 * {@code integration.channels.<id>.webhook.*}: HMAC signature verification of webhook calls.
 *
 * @param signatureHeader header carrying the signature (e.g. {@code X-Hub-Signature-256})
 * @param secret          shared secret (inject from the secret manager via {@code ${...}})
 * @param algorithm       JCA MAC algorithm, default {@code HmacSHA256}
 * @param prefix          optional prefix in the header value, e.g. {@code sha256=}
 * @param encoding        {@code hex} (default) or {@code base64}
 */
public record WebhookSettings(String signatureHeader, String secret, String algorithm, String prefix,
                              String encoding) {

    public WebhookSettings {
        algorithm = algorithm == null || algorithm.isBlank() ? "HmacSHA256" : algorithm;
        prefix = prefix == null ? "" : prefix;
        encoding = encoding == null || encoding.isBlank() ? "hex" : encoding;
    }

    @Override
    public String toString() {
        return "WebhookSettings[signatureHeader=" + signatureHeader + ", algorithm=" + algorithm + "]";
    }
}
