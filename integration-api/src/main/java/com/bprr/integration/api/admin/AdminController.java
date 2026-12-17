package com.bprr.integration.api.admin;

import java.security.Principal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.bprr.integration.core.definition.IntegrationDefinitions;
import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;
import com.bprr.integration.core.pipeline.ProcessingResult;
import com.bprr.integration.core.pipeline.ReplayService;
import com.bprr.integration.core.resilience.ConnectorRegistry;
import com.bprr.integration.core.spi.ExecutionRecord;
import com.bprr.integration.core.spi.ExecutionStatus;
import com.bprr.integration.core.spi.ExecutionStore;
import com.bprr.integration.core.spi.InboundChannelAdapter;

/**
 * Authenticated, audited operational API: configuration overview (no secrets), connector health, execution
 * tracking and controlled replay.
 */
@RestController
@RequestMapping("/api/v1/admin")
public class AdminController {

    private static final Logger audit = LoggerFactory.getLogger("integration.audit");

    private final IntegrationDefinitions definitions;
    private final ConnectorRegistry connectors;
    private final List<InboundChannelAdapter> inboundAdapters;
    private final ExecutionStore executions;
    private final ReplayService replayService;

    public AdminController(IntegrationDefinitions definitions, ConnectorRegistry connectors,
                           List<InboundChannelAdapter> inboundAdapters, ExecutionStore executions,
                           ReplayService replayService) {
        this.definitions = definitions;
        this.connectors = connectors;
        this.inboundAdapters = inboundAdapters;
        this.executions = executions;
        this.replayService = replayService;
    }

    @GetMapping("/integrations")
    public Map<String, Object> integrations() {
        var channelStatus = new LinkedHashMap<String, String>();
        inboundAdapters.forEach(a -> channelStatus.putAll(a.status()));

        var channels = new LinkedHashMap<String, Object>();
        definitions.channels().forEach((id, c) -> {
            var doc = new LinkedHashMap<String, Object>();
            doc.put("type", c.type());
            doc.put("enabled", c.isEnabled());
            doc.put("description", c.description());
            doc.put("route", c.route());
            doc.put("conditionalRoutes", c.routes());
            doc.put("allowedClients", c.allowedClients());
            doc.put("status", channelStatus.getOrDefault(id, c.isEnabled() ? "ACTIVE" : "DISABLED"));
            channels.put(id, doc);
        });

        var routes = new LinkedHashMap<String, Object>();
        definitions.routes().forEach((id, r) -> {
            var doc = new LinkedHashMap<String, Object>();
            doc.put("description", r.description());
            doc.put("messageType", r.messageType());
            doc.put("schema", r.validation().schema());
            doc.put("idempotency", r.idempotency().isEnabled());
            doc.put("targets", r.targets().stream().map(t -> Map.of("name", t.name(), "connector", t.connector()))
                    .toList());
            doc.put("reply", r.reply().isEnabled() ? String.valueOf(r.reply().connector()) : "disabled");
            doc.put("deadLetter", r.deadLetter() == null ? null : r.deadLetter().connector() + ":"
                    + r.deadLetter().destination());
            doc.put("retainPayload", r.isRetainPayload());
            routes.put(id, doc);
        });

        var connectorDocs = new LinkedHashMap<String, Object>();
        connectors.all().forEach(c -> connectorDocs.put(c.name(), Map.of(
                "type", c.type(),
                "circuitBreaker", c.circuitState(),
                "maxAttempts", c.definition().retry().maxAttempts())));

        var result = new LinkedHashMap<String, Object>();
        result.put("serviceId", definitions.serviceId());
        result.put("channels", channels);
        result.put("routes", routes);
        result.put("connectors", connectorDocs);
        return result;
    }

    @GetMapping("/executions")
    public List<ExecutionRecord> executions(@RequestParam(required = false) ExecutionStatus status,
                                            @RequestParam(required = false) String route,
                                            @RequestParam(required = false) String correlationId,
                                            @RequestParam(defaultValue = "50") int limit) {
        return executions.search(new ExecutionStore.Query(status, route, correlationId, limit));
    }

    @GetMapping("/executions/{messageId}")
    public ExecutionRecord execution(@PathVariable String messageId) {
        return executions.find(messageId).orElseThrow(() -> new IntegrationException(ErrorCategory.ROUTING,
                "EXECUTION_NOT_FOUND", "No execution with id '" + messageId + "'"));
    }

    @PostMapping("/executions/{messageId}/replay")
    public ResponseEntity<Map<String, Object>> replay(@PathVariable String messageId, Principal principal) {
        String user = principal == null ? "anonymous" : principal.getName();
        audit.info("action=replay-requested messageId={} user={}", messageId, user);
        ProcessingResult result = replayService.replay(messageId, user);
        var doc = new LinkedHashMap<String, Object>();
        doc.put("replayOf", messageId);
        doc.put("messageId", result.messageId());
        doc.put("correlationId", result.correlationId());
        doc.put("outcome", switch (result) {
            case ProcessingResult.Completed c -> "COMPLETED";
            case ProcessingResult.Duplicate d -> "DUPLICATE";
            case ProcessingResult.Failed f -> "FAILED:" + f.error().code();
        });
        return ResponseEntity.ok(doc);
    }
}
