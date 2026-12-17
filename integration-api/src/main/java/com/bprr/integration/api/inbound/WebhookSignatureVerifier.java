package com.bprr.integration.api.inbound;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import org.springframework.boot.context.properties.bind.Binder;

import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;

/** Verifies HMAC signatures of webhook channels in constant time. */
public final class WebhookSignatureVerifier {

    private final Binder binder;
    private final Map<String, WebhookSettings> settings = new ConcurrentHashMap<>();

    public WebhookSignatureVerifier(Binder binder) {
        this.binder = binder;
    }

    public WebhookSettings settings(String channelId) {
        return settings.computeIfAbsent(channelId, id -> {
            var bound = binder.bind("integration.channels." + id + ".webhook", WebhookSettings.class)
                    .orElseThrow(() -> new IllegalStateException("Webhook channel '" + id
                            + "' requires integration.channels." + id + ".webhook.signature-header and .secret"));
            if (bound.signatureHeader() == null || bound.secret() == null || bound.secret().isBlank()) {
                throw new IllegalStateException("Webhook channel '" + id + "' requires signature-header and secret");
            }
            return bound;
        });
    }

    public void verify(String channelId, String signatureHeaderValue, byte[] body) {
        var config = settings(channelId);
        if (signatureHeaderValue == null || !signatureHeaderValue.startsWith(config.prefix())) {
            throw new IntegrationException(ErrorCategory.AUTHENTICATION, "SIGNATURE_MISSING",
                    "Webhook signature header missing or malformed");
        }
        try {
            Mac mac = Mac.getInstance(config.algorithm());
            mac.init(new SecretKeySpec(config.secret().getBytes(StandardCharsets.UTF_8), config.algorithm()));
            byte[] expected = mac.doFinal(body);
            String provided = signatureHeaderValue.substring(config.prefix().length()).trim();
            byte[] providedBytes = "base64".equalsIgnoreCase(config.encoding())
                    ? Base64.getDecoder().decode(provided) : HexFormat.of().parseHex(provided.toLowerCase());
            if (!MessageDigest.isEqual(expected, providedBytes)) {
                throw new IntegrationException(ErrorCategory.AUTHENTICATION, "SIGNATURE_INVALID",
                        "Webhook signature does not match");
            }
        } catch (IllegalArgumentException e) {
            throw new IntegrationException(ErrorCategory.AUTHENTICATION, "SIGNATURE_INVALID",
                    "Webhook signature is not correctly encoded");
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Cannot compute webhook signature", e);
        }
    }
}
