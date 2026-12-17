package com.bprr.integration.core.support;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import com.bprr.integration.core.spi.ExecutionRecord;
import com.bprr.integration.core.spi.ExecutionStore;
import com.bprr.integration.core.spi.RetainedPayload;

/**
 * Bounded in-memory execution store for local development and tests (keeps the most recent entries).
 */
public final class InMemoryExecutionStore implements ExecutionStore {

    private final int capacity;
    private final Map<String, ExecutionRecord> records;
    private final Map<String, RetainedPayload> payloads = new LinkedHashMap<>();

    public InMemoryExecutionStore(int capacity) {
        this.capacity = capacity;
        this.records = new LinkedHashMap<>(16, 0.75f, false) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, ExecutionRecord> eldest) {
                boolean evict = size() > InMemoryExecutionStore.this.capacity;
                if (evict) {
                    payloads.remove(eldest.getKey());
                }
                return evict;
            }
        };
    }

    @Override
    public synchronized void started(ExecutionRecord record, RetainedPayload payload) {
        records.put(record.messageId(), record);
        if (payload != null) {
            payloads.put(record.messageId(), payload);
        }
    }

    @Override
    public synchronized void finished(ExecutionRecord record) {
        records.replace(record.messageId(), record);
    }

    @Override
    public synchronized Optional<ExecutionRecord> find(String messageId) {
        return Optional.ofNullable(records.get(messageId));
    }

    @Override
    public synchronized List<ExecutionRecord> search(Query query) {
        var result = new ArrayList<ExecutionRecord>();
        var all = new ArrayList<>(records.values());
        for (int i = all.size() - 1; i >= 0 && result.size() < query.limit(); i--) {
            var r = all.get(i);
            if ((query.status() == null || query.status() == r.status())
                    && (query.routeId() == null || query.routeId().equals(r.routeId()))
                    && (query.correlationId() == null || query.correlationId().equals(r.correlationId()))) {
                result.add(r);
            }
        }
        return result;
    }

    @Override
    public synchronized Optional<RetainedPayload> payload(String messageId) {
        return Optional.ofNullable(payloads.get(messageId));
    }

    @Override
    public synchronized int purgeBefore(Instant cutoff) {
        int before = records.size();
        records.values().removeIf(r -> {
            boolean old = r.receivedAt().isBefore(cutoff);
            if (old) {
                payloads.remove(r.messageId());
            }
            return old;
        });
        return before - records.size();
    }
}
