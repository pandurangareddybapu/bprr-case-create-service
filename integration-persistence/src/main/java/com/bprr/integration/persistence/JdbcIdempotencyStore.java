package com.bprr.integration.persistence;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;

import com.bprr.integration.core.spi.IdempotencyStore;

/**
 * Durable, replica-safe idempotency based on the primary key {@code (scope, idem_key)}: the INSERT is the atomic
 * claim. Expired or released keys can be re-claimed with a conditional UPDATE.
 */
public final class JdbcIdempotencyStore implements IdempotencyStore {

    private static final String IN_PROGRESS = "IN_PROGRESS";
    private static final String COMPLETED = "COMPLETED";

    private final JdbcClient jdbc;
    private final Clock clock;

    public JdbcIdempotencyStore(JdbcClient jdbc, Clock clock) {
        this.jdbc = jdbc;
        this.clock = clock;
    }

    @Override
    public Decision acquire(String scope, String key, String messageId, Duration ttl) {
        for (int attempt = 0; attempt < 3; attempt++) {
            Instant now = clock.instant();
            try {
                jdbc.sql("INSERT INTO integration_idempotency (scope, idem_key, message_id, status, created_at, "
                                + "expires_at) VALUES (:scope, :key, :id, :status, :now, :expires)")
                        .param("scope", scope).param("key", key).param("id", messageId)
                        .param("status", IN_PROGRESS)
                        .param("now", JdbcExecutionStore.ts(now))
                        .param("expires", JdbcExecutionStore.ts(now.plus(ttl)))
                        .update();
                return Decision.granted();
            } catch (DuplicateKeyException duplicate) {
                int reclaimed = jdbc.sql("UPDATE integration_idempotency SET message_id = :id, status = :status, "
                                + "created_at = :now, expires_at = :expires "
                                + "WHERE scope = :scope AND idem_key = :key AND expires_at < :now")
                        .param("scope", scope).param("key", key).param("id", messageId)
                        .param("status", IN_PROGRESS)
                        .param("now", JdbcExecutionStore.ts(now))
                        .param("expires", JdbcExecutionStore.ts(now.plus(ttl)))
                        .update();
                if (reclaimed == 1) {
                    return Decision.granted();
                }
                var existing = jdbc.sql("SELECT message_id, status FROM integration_idempotency "
                                + "WHERE scope = :scope AND idem_key = :key")
                        .param("scope", scope).param("key", key)
                        .query((rs, row) -> Decision.duplicateOf(rs.getString("message_id"),
                                IN_PROGRESS.equals(rs.getString("status"))))
                        .optional();
                if (existing.isPresent()) {
                    return existing.get();
                }
                // Row released concurrently: try again.
            }
        }
        throw new IllegalStateException("Could not claim idempotency key after concurrent modifications");
    }

    @Override
    public void complete(String scope, String key, String messageId) {
        jdbc.sql("UPDATE integration_idempotency SET status = :status "
                        + "WHERE scope = :scope AND idem_key = :key AND message_id = :id")
                .param("status", COMPLETED).param("scope", scope).param("key", key).param("id", messageId)
                .update();
    }

    @Override
    public void release(String scope, String key, String messageId) {
        jdbc.sql("DELETE FROM integration_idempotency WHERE scope = :scope AND idem_key = :key AND message_id = :id")
                .param("scope", scope).param("key", key).param("id", messageId)
                .update();
    }

    @Override
    public int purgeExpired() {
        return jdbc.sql("DELETE FROM integration_idempotency WHERE expires_at < :now")
                .param("now", JdbcExecutionStore.ts(clock.instant()))
                .update();
    }
}
