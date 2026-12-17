package com.bprr.integration.persistence;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

import com.bprr.integration.core.spi.ExecutionRecord;
import com.bprr.integration.core.spi.ExecutionStatus;
import com.bprr.integration.core.spi.ExecutionStore;
import com.bprr.integration.core.spi.RetainedPayload;

import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

/**
 * JDBC execution tracking (PostgreSQL in production). Payloads are only stored for routes that opt in, encrypted.
 */
public final class JdbcExecutionStore implements ExecutionStore {

    private static final String COLUMNS = "message_id, correlation_id, causation_id, channel_id, route_id, "
            + "message_type, client_id, transport, idempotency_key, status, error_category, error_code, "
            + "error_message, dead_lettered, received_at, completed_at";

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final PayloadProtector protector;
    private final ObjectMapper objectMapper;
    private final Clock clock;

    /**
     * @param protector {@code null} disables payload retention (configuration validation rejects routes that
     *                  request retention without a key)
     */
    public JdbcExecutionStore(JdbcClient jdbc, TransactionTemplate tx, PayloadProtector protector,
                              ObjectMapper objectMapper, Clock clock) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.protector = protector;
        this.objectMapper = objectMapper;
        this.clock = clock;
    }

    public boolean supportsPayloadRetention() {
        return protector != null;
    }

    @Override
    public void started(ExecutionRecord r, RetainedPayload payload) {
        tx.executeWithoutResult(status -> {
            jdbc.sql("INSERT INTO integration_execution (" + COLUMNS + ") VALUES "
                            + "(:id, :corr, :cause, :channel, :route, :type, :client, :transport, :key, :status, "
                            + ":cat, :code, :msg, :dlq, :received, :completed)")
                    .params(params(r))
                    .update();
            if (payload != null && protector != null) {
                var doc = new LinkedHashMap<String, Object>();
                doc.put("headers", payload.headers());
                doc.put("body", Base64.getEncoder().encodeToString(payload.body()));
                jdbc.sql("INSERT INTO integration_payload (message_id, key_id, content, created_at) "
                                + "VALUES (:id, :keyId, :content, :created)")
                        .param("id", r.messageId())
                        .param("keyId", protector.keyId())
                        .param("content", protector.encrypt(objectMapper.writeValueAsBytes(doc)))
                        .param("created", ts(clock.instant()))
                        .update();
            }
        });
    }

    @Override
    public void finished(ExecutionRecord r) {
        jdbc.sql("UPDATE integration_execution SET status = :status, idempotency_key = :key, "
                        + "error_category = :cat, error_code = :code, error_message = :msg, dead_lettered = :dlq, "
                        + "completed_at = :completed WHERE message_id = :id")
                .params(params(r))
                .update();
    }

    @Override
    public Optional<ExecutionRecord> find(String messageId) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM integration_execution WHERE message_id = :id")
                .param("id", messageId)
                .query(JdbcExecutionStore::map)
                .optional();
    }

    @Override
    public List<ExecutionRecord> search(Query query) {
        var sql = new StringBuilder("SELECT " + COLUMNS + " FROM integration_execution WHERE 1 = 1");
        var params = new LinkedHashMap<String, Object>();
        if (query.status() != null) {
            sql.append(" AND status = :status");
            params.put("status", query.status().name());
        }
        if (query.routeId() != null) {
            sql.append(" AND route_id = :route");
            params.put("route", query.routeId());
        }
        if (query.correlationId() != null) {
            sql.append(" AND correlation_id = :corr");
            params.put("corr", query.correlationId());
        }
        sql.append(" ORDER BY received_at DESC FETCH FIRST ").append(query.limit()).append(" ROWS ONLY");
        return new ArrayList<>(jdbc.sql(sql.toString()).params(params).query(JdbcExecutionStore::map).list());
    }

    @Override
    public Optional<RetainedPayload> payload(String messageId) {
        if (protector == null) {
            return Optional.empty();
        }
        return jdbc.sql("SELECT content FROM integration_payload WHERE message_id = :id")
                .param("id", messageId)
                .query(String.class)
                .optional()
                .map(content -> {
                    Map<String, Object> doc = objectMapper.readValue(protector.decrypt(content),
                            new TypeReference<Map<String, Object>>() { });
                    @SuppressWarnings("unchecked")
                    Map<String, String> headers = (Map<String, String>) doc.getOrDefault("headers", Map.of());
                    return new RetainedPayload(headers, Base64.getDecoder().decode((String) doc.get("body")));
                });
    }

    @Override
    public int purgeBefore(Instant cutoff) {
        return tx.execute(status -> {
            jdbc.sql("DELETE FROM integration_payload WHERE message_id IN "
                            + "(SELECT message_id FROM integration_execution WHERE received_at < :cutoff)")
                    .param("cutoff", ts(cutoff))
                    .update();
            return jdbc.sql("DELETE FROM integration_execution WHERE received_at < :cutoff")
                    .param("cutoff", ts(cutoff))
                    .update();
        });
    }

    private static Map<String, Object> params(ExecutionRecord r) {
        var p = new LinkedHashMap<String, Object>();
        p.put("id", r.messageId());
        p.put("corr", r.correlationId());
        p.put("cause", r.causationId());
        p.put("channel", r.channelId());
        p.put("route", r.routeId());
        p.put("type", r.messageType());
        p.put("client", r.clientId());
        p.put("transport", r.transport());
        p.put("key", r.idempotencyKey());
        p.put("status", r.status().name());
        p.put("cat", r.errorCategory());
        p.put("code", r.errorCode());
        p.put("msg", r.errorMessage());
        p.put("dlq", r.deadLettered());
        p.put("received", ts(r.receivedAt()));
        p.put("completed", ts(r.completedAt()));
        return p;
    }

    private static ExecutionRecord map(ResultSet rs, int row) throws SQLException {
        return new ExecutionRecord(rs.getString("message_id"), rs.getString("correlation_id"),
                rs.getString("causation_id"), rs.getString("channel_id"), rs.getString("route_id"),
                rs.getString("message_type"), rs.getString("client_id"), rs.getString("transport"),
                rs.getString("idempotency_key"), ExecutionStatus.valueOf(rs.getString("status")),
                rs.getString("error_category"), rs.getString("error_code"), rs.getString("error_message"),
                rs.getBoolean("dead_lettered"), instant(rs, "received_at"), instant(rs, "completed_at"));
    }

    static OffsetDateTime ts(Instant instant) {
        return instant == null ? null : OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }

    static Instant instant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime value = rs.getObject(column, OffsetDateTime.class);
        return value == null ? null : value.toInstant();
    }
}
