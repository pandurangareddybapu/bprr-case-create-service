package com.bprr.integration.core.spi;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * Port for technical execution tracking (operational metadata only).
 */
public interface ExecutionStore {

    void started(ExecutionRecord record, RetainedPayload payload);

    void finished(ExecutionRecord record);

    Optional<ExecutionRecord> find(String messageId);

    List<ExecutionRecord> search(Query query);

    Optional<RetainedPayload> payload(String messageId);

    /** Deletes executions (and retained payloads) received before {@code cutoff}; returns rows removed. */
    int purgeBefore(Instant cutoff);

    /**
     * @param status  optional status filter
     * @param routeId optional route filter
     * @param limit   maximum rows (capped by the implementation)
     */
    record Query(ExecutionStatus status, String routeId, String correlationId, int limit) {

        public Query {
            limit = limit <= 0 ? 50 : Math.min(limit, 500);
        }
    }
}
