package com.bprr.integration.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.Map;
import java.util.UUID;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

import com.bprr.integration.core.spi.ExecutionRecord;
import com.bprr.integration.core.spi.ExecutionStatus;
import com.bprr.integration.core.spi.ExecutionStore;
import com.bprr.integration.core.spi.RetainedPayload;

import tools.jackson.databind.json.JsonMapper;

/** Runs the real Flyway migration on H2 in PostgreSQL compatibility mode. */
class JdbcStoresTest {

    private static final String KEY = Base64.getEncoder().encodeToString(new byte[32]);

    private final Clock clock = Clock.fixed(Instant.parse("2026-03-01T10:00:00Z"), ZoneOffset.UTC);
    private JdbcClient jdbc;
    private JdbcExecutionStore executions;
    private JdbcIdempotencyStore idempotency;

    @BeforeEach
    void setUp() {
        var dataSource = new DriverManagerDataSource("jdbc:h2:mem:" + UUID.randomUUID()
                + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1", "sa", "");
        Flyway.configure().dataSource(dataSource).locations("classpath:db/migration/integration").load().migrate();
        jdbc = JdbcClient.create(dataSource);
        executions = new JdbcExecutionStore(jdbc, new TransactionTemplate(new DataSourceTransactionManager(dataSource)),
                new PayloadProtector(KEY, "k1"), JsonMapper.builder().build(), clock);
        idempotency = new JdbcIdempotencyStore(jdbc, clock);
    }

    private ExecutionRecord record(String id, Instant received) {
        return new ExecutionRecord(id, "corr-" + id, null, "channel", "route", "Type", "client", "rest", null,
                ExecutionStatus.RECEIVED, null, null, null, false, received, null);
    }

    @Test
    void tracksExecutionLifecycle() {
        executions.started(record("m1", clock.instant()), null);
        executions.finished(record("m1", clock.instant()).withIdempotencyKey("k")
                .finish(ExecutionStatus.FAILED, "TRANSIENT", "HTTP_503", "down", true, clock.instant()));

        var found = executions.find("m1").orElseThrow();
        assertThat(found.status()).isEqualTo(ExecutionStatus.FAILED);
        assertThat(found.errorCode()).isEqualTo("HTTP_503");
        assertThat(found.deadLettered()).isTrue();
        assertThat(found.idempotencyKey()).isEqualTo("k");
        assertThat(found.receivedAt()).isEqualTo(clock.instant());

        assertThat(executions.search(new ExecutionStore.Query(ExecutionStatus.FAILED, "route", null, 10)))
                .extracting(ExecutionRecord::messageId).containsExactly("m1");
        assertThat(executions.search(new ExecutionStore.Query(ExecutionStatus.COMPLETED, null, null, 10))).isEmpty();
    }

    @Test
    void retainedPayloadIsEncryptedAndRoundTrips() {
        byte[] body = "{\"secret\":\"value\"}".getBytes();
        executions.started(record("m2", clock.instant()), new RetainedPayload(Map.of("x-a", "1"), body));

        String stored = jdbc.sql("SELECT content FROM integration_payload WHERE message_id = 'm2'")
                .query(String.class).single();
        assertThat(stored).doesNotContain("secret");
        var payload = executions.payload("m2").orElseThrow();
        assertThat(payload.body()).isEqualTo(body);
        assertThat(payload.headers()).containsEntry("x-a", "1");
    }

    @Test
    void purgeRemovesOldExecutionsAndPayloads() {
        executions.started(record("old", clock.instant().minus(Duration.ofDays(40))),
                new RetainedPayload(Map.of(), "{}".getBytes()));
        executions.started(record("new", clock.instant()), null);
        assertThat(executions.purgeBefore(clock.instant().minus(Duration.ofDays(30)))).isEqualTo(1);
        assertThat(executions.find("old")).isEmpty();
        assertThat(executions.find("new")).isPresent();
    }

    @Test
    void idempotencyClaimsAreExclusive() {
        assertThat(idempotency.acquire("route", "key", "m1", Duration.ofHours(1)).acquired()).isTrue();
        var duplicate = idempotency.acquire("route", "key", "m2", Duration.ofHours(1));
        assertThat(duplicate.acquired()).isFalse();
        assertThat(duplicate.existingMessageId()).isEqualTo("m1");
        assertThat(duplicate.inProgress()).isTrue();

        idempotency.complete("route", "key", "m1");
        assertThat(idempotency.acquire("route", "key", "m3", Duration.ofHours(1)).inProgress()).isFalse();

        idempotency.release("route", "key", "m1");
        assertThat(idempotency.acquire("route", "key", "m4", Duration.ofHours(1)).acquired()).isTrue();
    }

    @Test
    void expiredKeysCanBeReclaimedAndPurged() {
        idempotency.acquire("route", "key", "m1", Duration.ofSeconds(-1));
        assertThat(idempotency.acquire("route", "key", "m2", Duration.ofHours(1)).acquired()).isTrue();
        idempotency.acquire("route", "other", "m3", Duration.ofSeconds(-1));
        assertThat(idempotency.purgeExpired()).isEqualTo(1);
    }

    @Test
    void wrongKeyCannotDecrypt() {
        executions.started(record("m5", clock.instant()), new RetainedPayload(Map.of(), "{}".getBytes()));
        var otherKey = new JdbcExecutionStore(jdbc, null,
                new PayloadProtector(Base64.getEncoder().encodeToString(new byte[] {
                        1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1}),
                        "k2"), JsonMapper.builder().build(), clock);
        assertThatThrownBy(() -> otherKey.payload("m5")).isInstanceOf(IllegalStateException.class);
    }
}
