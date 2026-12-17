package com.bprr.integration.core.support;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import com.bprr.integration.core.spi.IdempotencyStore;

/**
 * Single-instance idempotency store for local development and tests. Not suitable for multiple replicas.
 */
public final class InMemoryIdempotencyStore implements IdempotencyStore {

    private enum State { IN_PROGRESS, COMPLETED }

    private record Entry(String messageId, State state, Instant expiresAt) {
    }

    private final ConcurrentHashMap<String, Entry> entries = new ConcurrentHashMap<>();
    private final Clock clock;

    public InMemoryIdempotencyStore(Clock clock) {
        this.clock = clock;
    }

    @Override
    public Decision acquire(String scope, String key, String messageId, Duration ttl) {
        Instant now = clock.instant();
        var outcome = new AtomicReference<Decision>();
        entries.compute(scope + '\u0000' + key, (k, existing) -> {
            if (existing == null || existing.expiresAt().isBefore(now)) {
                outcome.set(Decision.granted());
                return new Entry(messageId, State.IN_PROGRESS, now.plus(ttl));
            }
            outcome.set(Decision.duplicateOf(existing.messageId(), existing.state() == State.IN_PROGRESS));
            return existing;
        });
        return outcome.get();
    }

    @Override
    public void complete(String scope, String key, String messageId) {
        entries.computeIfPresent(scope + '\u0000' + key, (k, e) -> e.messageId().equals(messageId)
                ? new Entry(messageId, State.COMPLETED, e.expiresAt()) : e);
    }

    @Override
    public void release(String scope, String key, String messageId) {
        entries.computeIfPresent(scope + '\u0000' + key, (k, e) -> e.messageId().equals(messageId) ? null : e);
    }

    @Override
    public int purgeExpired() {
        Instant now = clock.instant();
        int before = entries.size();
        entries.values().removeIf(e -> e.expiresAt().isBefore(now));
        return before - entries.size();
    }
}
