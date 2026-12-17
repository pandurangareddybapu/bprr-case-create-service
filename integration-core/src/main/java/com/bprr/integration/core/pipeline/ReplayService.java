package com.bprr.integration.core.pipeline;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;
import com.bprr.integration.core.message.InboundRequest;
import com.bprr.integration.core.spi.ExecutionStore;

/**
 * Controlled, audited re-processing of a previous execution. Requires the route to retain payloads
 * ({@code retain-payload: true}); otherwise replay is done from the dead-letter destination.
 */
public final class ReplayService {

    private static final Logger audit = LoggerFactory.getLogger("integration.audit");

    private final MessageProcessor processor;
    private final ExecutionStore executionStore;

    public ReplayService(MessageProcessor processor, ExecutionStore executionStore) {
        this.processor = processor;
        this.executionStore = executionStore;
    }

    public ProcessingResult replay(String messageId, String requestedBy) {
        var record = executionStore.find(messageId)
                .orElseThrow(() -> new IntegrationException(ErrorCategory.ROUTING, "EXECUTION_NOT_FOUND",
                        "No execution with id '" + messageId + "'"));
        var payload = executionStore.payload(messageId)
                .orElseThrow(() -> new IntegrationException(ErrorCategory.CONTRACT, "PAYLOAD_NOT_RETAINED",
                        "Payload of execution '" + messageId + "' was not retained; replay from the dead-letter "
                                + "destination instead"));
        audit.info("action=replay messageId={} route={} requestedBy={}", messageId, record.routeId(), requestedBy);
        var result = processor.process(new InboundRequest(record.channelId(), payload.body(), payload.headers(),
                record.clientId(), "replay"), ProcessingOptions.replay(messageId));
        audit.info("action=replay-result messageId={} newMessageId={} outcome={} requestedBy={}", messageId,
                result.messageId(), result.getClass().getSimpleName(), requestedBy);
        return result;
    }
}
