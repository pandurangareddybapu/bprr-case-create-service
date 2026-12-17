package com.bprr.integration.mapping;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Technical helper functions available to expressions as {@code #name(...)}. Deliberately generic: no business
 * calculations belong here.
 */
public final class ExpressionFunctions {

    private static volatile Clock clock = Clock.systemUTC();

    private ExpressionFunctions() {
    }

    static void useClock(Clock newClock) {
        clock = newClock;
    }

    /** Random UUID string. */
    public static String uuid() {
        return UUID.randomUUID().toString();
    }

    /** Current instant, ISO-8601 UTC. */
    public static String now() {
        return Instant.now(clock).toString();
    }

    /** Current date, ISO-8601 UTC. */
    public static String today() {
        return LocalDate.now(clock.withZone(ZoneOffset.UTC)).toString();
    }

    public static long epochMillis() {
        return clock.millis();
    }

    public static String base64(String value) {
        return value == null ? null : Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    /** SHA-256 hex digest, e.g. for deriving stable idempotency keys from several fields. */
    public static String sha256(String value) {
        if (value == null) {
            return null;
        }
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Masks all but the last {@code visible} characters. */
    public static String mask(String value, int visible) {
        if (value == null) {
            return null;
        }
        int keep = Math.max(0, Math.min(visible, value.length()));
        return "*".repeat(value.length() - keep) + value.substring(value.length() - keep);
    }

    static Map<String, Method> all() {
        var map = new LinkedHashMap<String, Method>();
        try {
            map.put("uuid", ExpressionFunctions.class.getMethod("uuid"));
            map.put("now", ExpressionFunctions.class.getMethod("now"));
            map.put("today", ExpressionFunctions.class.getMethod("today"));
            map.put("epochMillis", ExpressionFunctions.class.getMethod("epochMillis"));
            map.put("base64", ExpressionFunctions.class.getMethod("base64", String.class));
            map.put("sha256", ExpressionFunctions.class.getMethod("sha256", String.class));
            map.put("mask", ExpressionFunctions.class.getMethod("mask", String.class, int.class));
        } catch (NoSuchMethodException e) {
            throw new IllegalStateException(e);
        }
        return map;
    }
}
