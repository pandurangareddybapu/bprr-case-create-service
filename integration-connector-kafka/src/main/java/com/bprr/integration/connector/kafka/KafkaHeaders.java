package com.bprr.integration.connector.kafka;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

import com.bprr.integration.core.message.StandardHeaders;

/**
 * Converts between Kafka binary headers and the envelope's string headers. Values that are not valid UTF-8 (for
 * example the binary {@code kafka_correlationId} of {@code ReplyingKafkaTemplate}) are carried as
 * {@code b64:<base64>} and decoded back to bytes on the way out, so request/reply correlation survives intact.
 */
final class KafkaHeaders {

    private KafkaHeaders() {
    }

    static Map<String, String> toMap(Headers headers) {
        var map = new LinkedHashMap<String, String>();
        for (Header header : headers) {
            if (header.value() != null) {
                map.put(header.key(), decode(header.value()));
            }
        }
        return map;
    }

    static byte[] toBytes(String value) {
        if (value.startsWith(StandardHeaders.BINARY_PREFIX)) {
            return Base64.getDecoder().decode(value.substring(StandardHeaders.BINARY_PREFIX.length()));
        }
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static String decode(byte[] value) {
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(value))
                    .toString();
        } catch (CharacterCodingException e) {
            return StandardHeaders.BINARY_PREFIX + Base64.getEncoder().encodeToString(value);
        }
    }
}
