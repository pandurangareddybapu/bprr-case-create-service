package com.bprr.integration.core.support;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

class InMemoryIdempotencyStoreTest {

    private final AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-01-01T00:00:00Z"));
    private final Clock clock = new Clock() {
        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now.get();
        }
    };
    private final InMemoryIdempotencyStore store = new InMemoryIdempotencyStore(clock);

    @Test
    void secondClaimIsDuplicateUntilReleasedOrExpired() {
        assertThat(store.acquire("r", "k", "m1", Duration.ofMinutes(5)).acquired()).isTrue();
        var duplicate = store.acquire("r", "k", "m2", Duration.ofMinutes(5));
        assertThat(duplicate.acquired()).isFalse();
        assertThat(duplicate.existingMessageId()).isEqualTo("m1");
        assertThat(duplicate.inProgress()).isTrue();

        store.complete("r", "k", "m1");
        assertThat(store.acquire("r", "k", "m3", Duration.ofMinutes(5)).inProgress()).isFalse();

        now.set(now.get().plus(Duration.ofMinutes(6)));
        assertThat(store.acquire("r", "k", "m4", Duration.ofMinutes(5)).acquired()).isTrue();
    }

    @Test
    void releaseAllowsRetryAndScopesAreIndependent() {
        store.acquire("r", "k", "m1", Duration.ofMinutes(5));
        assertThat(store.acquire("other-route", "k", "m2", Duration.ofMinutes(5)).acquired()).isTrue();
        store.release("r", "k", "someone-else");
        assertThat(store.acquire("r", "k", "m3", Duration.ofMinutes(5)).acquired()).isFalse();
        store.release("r", "k", "m1");
        assertThat(store.acquire("r", "k", "m3", Duration.ofMinutes(5)).acquired()).isTrue();
    }

    @Test
    void purgeRemovesExpiredKeys() {
        store.acquire("r", "a", "m1", Duration.ofMinutes(1));
        store.acquire("r", "b", "m2", Duration.ofMinutes(10));
        now.set(now.get().plus(Duration.ofMinutes(2)));
        assertThat(store.purgeExpired()).isEqualTo(1);
    }
}
