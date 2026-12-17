package com.bprr.integration.core.spi;

import java.time.Duration;

/**
 * Durable duplicate detection. Keys are scoped per route.
 */
public interface IdempotencyStore {

    /**
     * Atomically claims a key. Succeeds when the key is unknown, expired, or a previous attempt failed.
     */
    Decision acquire(String scope, String key, String messageId, Duration ttl);

    /** Marks the claim as completed: later messages with the same key are duplicates until the TTL expires. */
    void complete(String scope, String key, String messageId);

    /** Releases a claim after a failure so the message can be redelivered or replayed. */
    void release(String scope, String key, String messageId);

    /** Removes expired keys; returns the number removed. */
    int purgeExpired();

    /**
     * @param acquired          whether the caller owns the key now
     * @param existingMessageId the message that already owns the key when not acquired
     * @param inProgress        whether the existing owner is still processing
     */
    record Decision(boolean acquired, String existingMessageId, boolean inProgress) {

        public static Decision granted() {
            return new Decision(true, null, false);
        }

        public static Decision duplicateOf(String messageId, boolean inProgress) {
            return new Decision(false, messageId, inProgress);
        }
    }
}
