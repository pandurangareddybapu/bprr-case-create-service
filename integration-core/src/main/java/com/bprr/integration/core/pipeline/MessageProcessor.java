package com.bprr.integration.core.pipeline;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import com.bprr.integration.core.definition.ChannelDefinition;
import com.bprr.integration.core.definition.IntegrationDefinitions;
import com.bprr.integration.core.definition.ReplyDefinition;
import com.bprr.integration.core.definition.RouteDefinition;
import com.bprr.integration.core.definition.TargetDefinition;
import com.bprr.integration.core.definition.ValidationDefinition;
import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;
import com.bprr.integration.core.message.InboundRequest;
import com.bprr.integration.core.message.IntegrationMessage;
import com.bprr.integration.core.message.StandardHeaders;
import com.bprr.integration.core.resilience.ConnectorRegistry;
import com.bprr.integration.core.spi.DeliveryRequest;
import com.bprr.integration.core.spi.DeliveryResult;
import com.bprr.integration.core.spi.ExecutionRecord;
import com.bprr.integration.core.spi.ExecutionStatus;
import com.bprr.integration.core.spi.ExecutionStore;
import com.bprr.integration.core.spi.ExpressionEngine;
import com.bprr.integration.core.spi.ExpressionScope;
import com.bprr.integration.core.spi.IdempotencyStore;
import com.bprr.integration.core.spi.RetainedPayload;
import com.bprr.integration.core.spi.SchemaValidator;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.NullNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * The configuration-driven integration pipeline. Every inbound adapter calls {@link #process}; the steps applied
 * are entirely defined by {@link IntegrationDefinitions}:
 *
 * <ol>
 *     <li>channel resolution, client authorisation and payload size check</li>
 *     <li>JSON parsing into the standard {@link IntegrationMessage} envelope</li>
 *     <li>content-based route selection</li>
 *     <li>idempotency / duplicate detection</li>
 *     <li>header, schema-version and JSON Schema validation</li>
 *     <li>transformation</li>
 *     <li>delivery to (conditionally selected) targets through resilient connectors</li>
 *     <li>reply to the requestor</li>
 *     <li>on failure: error reply, dead-lettering and execution tracking</li>
 * </ol>
 *
 * Delivery semantics are at-least-once; downstream systems receive {@code x-message-id} and
 * {@code idempotency-key} headers to de-duplicate.
 */
public final class MessageProcessor {

    private static final Logger log = LoggerFactory.getLogger(MessageProcessor.class);

    private final IntegrationDefinitions definitions;
    private final ConnectorRegistry connectors;
    private final ExpressionEngine expressions;
    private final SchemaValidator schemaValidator;
    private final IdempotencyStore idempotencyStore;
    private final ExecutionStore executionStore;
    private final ObjectMapper objectMapper;
    private final ObservationRegistry observationRegistry;
    private final MeterRegistry meterRegistry;
    private final Clock clock;
    private final Supplier<String> idGenerator;

    public MessageProcessor(IntegrationDefinitions definitions, ConnectorRegistry connectors,
                            ExpressionEngine expressions, SchemaValidator schemaValidator,
                            IdempotencyStore idempotencyStore, ExecutionStore executionStore,
                            ObjectMapper objectMapper, ObservationRegistry observationRegistry,
                            MeterRegistry meterRegistry, Clock clock) {
        this(definitions, connectors, expressions, schemaValidator, idempotencyStore, executionStore, objectMapper,
                observationRegistry, meterRegistry, clock, () -> UUID.randomUUID().toString());
    }

    public MessageProcessor(IntegrationDefinitions definitions, ConnectorRegistry connectors,
                            ExpressionEngine expressions, SchemaValidator schemaValidator,
                            IdempotencyStore idempotencyStore, ExecutionStore executionStore,
                            ObjectMapper objectMapper, ObservationRegistry observationRegistry,
                            MeterRegistry meterRegistry, Clock clock, Supplier<String> idGenerator) {
        this.definitions = definitions;
        this.connectors = connectors;
        this.expressions = expressions;
        this.schemaValidator = schemaValidator;
        this.idempotencyStore = idempotencyStore;
        this.executionStore = executionStore;
        this.objectMapper = objectMapper;
        this.observationRegistry = observationRegistry;
        this.meterRegistry = meterRegistry;
        this.clock = clock;
        this.idGenerator = idGenerator;
    }

    public IntegrationDefinitions definitions() {
        return definitions;
    }

    public ProcessingResult process(InboundRequest request) {
        return process(request, ProcessingOptions.DEFAULT);
    }

    /**
     * Processes one inbound request.
     *
     * @throws IntegrationException      ROUTING when the channel is unknown/disabled, AUTHORIZATION when the client
     *                                   may not use the channel (nothing is recorded in these cases)
     * @throws DeadLetterFailedException when a failed message could not be dead-lettered (do not acknowledge)
     */
    public ProcessingResult process(InboundRequest request, ProcessingOptions options) {
        ChannelDefinition channel = definitions.channel(request.channelId())
                .orElseThrow(() -> new IntegrationException(ErrorCategory.ROUTING, "UNKNOWN_CHANNEL",
                        "Unknown inbound channel '" + request.channelId() + "'"));
        if (!channel.isEnabled()) {
            throw new IntegrationException(ErrorCategory.ROUTING, "CHANNEL_DISABLED",
                    "Inbound channel '" + request.channelId() + "' is disabled");
        }
        authorize(request, channel);

        IntegrationMessage message = envelope(request, options);
        Observation observation = Observation.createNotStarted("integration.message", observationRegistry)
                .contextualName("integration " + request.channelId())
                .lowCardinalityKeyValue("channel", request.channelId())
                .highCardinalityKeyValue("correlation.id", message.correlationId())
                .highCardinalityKeyValue("message.id", message.messageId());
        return observation.observe(() -> withMdc(message, () -> {
            ProcessingResult result = doProcess(request, channel, message, options);
            observation.lowCardinalityKeyValue("route", String.valueOf(result.routeId()));
            observation.lowCardinalityKeyValue("outcome", outcome(result));
            observation.lowCardinalityKeyValue("error.category", result instanceof ProcessingResult.Failed f
                    ? f.error().category().name() : "none");
            return result;
        }));
    }

    private ProcessingResult doProcess(InboundRequest request, ChannelDefinition channel,
                                       IntegrationMessage envelope, ProcessingOptions options) {
        IntegrationException early = null;
        JsonNode payload = NullNode.getInstance();
        try {
            payload = parse(request, channel);
        } catch (IntegrationException e) {
            early = e;
        }
        IntegrationMessage message = envelope.withPayload(payload);

        String routeId = channel.route();
        if (early == null) {
            try {
                routeId = selectRoute(channel, message);
            } catch (IntegrationException e) {
                early = e;
            }
        }
        RouteDefinition route = definitions.route(routeId).orElse(null);
        if (route == null && early == null) {
            early = new IntegrationException(ErrorCategory.ROUTING, "UNKNOWN_ROUTE", "Route '" + routeId
                    + "' is not configured");
        }
        if (route != null && message.messageType() == null && route.messageType() != null) {
            message = message.withMessageType(route.messageType());
        }
        MDC.put("route", String.valueOf(routeId));

        var record = new ExecutionRecord(message.messageId(), message.correlationId(), message.causationId(),
                request.channelId(), routeId, message.messageType(), message.clientId(),
                request.transport(), null, ExecutionStatus.RECEIVED, null, null, null, false,
                message.receivedAt(), null);
        executionStore.started(record, route != null && route.isRetainPayload()
                ? new RetainedPayload(request.headers(), request.body()) : null);

        var execution = new Execution(request, message, routeId, route, record);
        if (early != null) {
            return fail(execution, early);
        }
        try {
            return execute(execution, options);
        } catch (IntegrationException e) {
            return fail(execution, e);
        } catch (RuntimeException e) {
            log.error("Unexpected failure while processing message", e);
            return fail(execution, new IntegrationException(ErrorCategory.TRANSIENT, "INTERNAL_ERROR",
                    "Unexpected internal error: " + e.getClass().getSimpleName(), e));
        }
    }

    private ProcessingResult execute(Execution ex, ProcessingOptions options) {
        RouteDefinition route = ex.route;
        IntegrationMessage message = ex.message;
        ExpressionScope scope = ExpressionScope.of(message, ex.routeId);

        if (route.idempotency().isEnabled() && !options.skipIdempotency()) {
            String key = expressions.evaluateString(route.idempotency().keyExpression(), scope);
            if (key == null || key.isBlank()) {
                throw new IntegrationException(ErrorCategory.CONTRACT, "IDEMPOTENCY_KEY_MISSING",
                        "Idempotency key expression produced no value");
            }
            ex.record = ex.record.withIdempotencyKey(key);
            var decision = idempotencyStore.acquire(ex.routeId, key, message.messageId(),
                    route.idempotency().ttl());
            if (!decision.acquired()) {
                counter("integration.messages.duplicates", ex.routeId).increment();
                log.info("Duplicate message ignored (idempotency key already used by {})",
                        decision.existingMessageId());
                executionStore.finished(ex.record.finish(ExecutionStatus.DUPLICATE, null, "DUPLICATE",
                        "Duplicate of " + decision.existingMessageId(), false, clock.instant()));
                return new ProcessingResult.Duplicate(message.messageId(), message.correlationId(), ex.routeId,
                        decision.existingMessageId(), decision.inProgress());
            }
            ex.idempotencyKey = key;
        }

        validate(route.validation(), message);

        JsonNode body = expressions.transform(route.transform(), scope, message.payload());
        scope = scope.withBody(body);

        JsonNode response = null;
        Map<String, Object> deliveryMetadata = new LinkedHashMap<>();
        int delivered = 0;
        for (TargetDefinition target : route.targets()) {
            if (!expressions.matches(target.when(), scope)) {
                continue;
            }
            JsonNode targetBody = target.transform() == null
                    ? body : expressions.transform(target.transform(), scope, body);
            String destination = resolve(target.destination(), target.destinationExpression(), scope);
            Map<String, String> headers = outboundHeaders(ex, message.messageType(), target.headers(), scope);
            DeliveryResult result = connectors.get(target.connector())
                    .deliver(new DeliveryRequest(message, targetBody, destination, headers));
            delivered++;
            deliveryMetadata.put(target.name(), result.metadata());
            if (target.isCaptureResponse() && result.body() != null && !result.body().isNull()) {
                response = result.body();
                scope = scope.withResponse(response);
            }
        }
        if (delivered == 0 && !route.targets().isEmpty()) {
            throw new IntegrationException(ErrorCategory.ROUTING, "NO_TARGET_MATCHED",
                    "No target condition matched for route '" + ex.routeId + "'");
        }

        JsonNode reply = null;
        if (route.reply().isEnabled()) {
            reply = expressions.transform(route.reply().success(), scope, response != null ? response : body);
            publishReply(ex, reply, scope);
        }

        if (ex.idempotencyKey != null) {
            idempotencyStore.complete(ex.routeId, ex.idempotencyKey, message.messageId());
        }
        executionStore.finished(ex.record.finish(ExecutionStatus.COMPLETED, null, null, null, false,
                clock.instant()));
        log.info("Message processed: route={}, targets={}", ex.routeId, delivered);
        return new ProcessingResult.Completed(message.messageId(), message.correlationId(), ex.routeId,
                reply != null ? reply : response, deliveryMetadata);
    }

    private ProcessingResult fail(Execution ex, IntegrationException error) {
        IntegrationMessage message = ex.message;
        RouteDefinition route = ex.route;
        if (ex.idempotencyKey != null) {
            try {
                idempotencyStore.release(ex.routeId, ex.idempotencyKey, message.messageId());
            } catch (RuntimeException e) {
                log.error("Could not release idempotency key", e);
            }
        }

        boolean replied = false;
        JsonNode errorReply = null;
        if (route != null && route.reply().isEnabled() && route.reply().isOnError()) {
            try {
                var scope = ExpressionScope.of(message, ex.routeId).withError(errorFields(error));
                errorReply = expressions.transform(route.reply().error(), scope, defaultErrorDocument(message, error));
                replied = publishReply(ex, errorReply, scope);
            } catch (RuntimeException e) {
                log.error("Could not publish error reply", e);
            }
        }

        boolean deadLettered = false;
        if (route != null && route.deadLetter() != null && route.deadLetter().connector() != null) {
            try {
                deadLetter(ex, error);
                deadLettered = true;
                counter("integration.messages.dead-lettered", ex.routeId).increment();
            } catch (RuntimeException e) {
                executionStore.finished(ex.record.finish(ExecutionStatus.FAILED, error.category().name(),
                        error.code(), truncate(error.getMessage()), false, clock.instant()));
                log.error("Dead-lettering failed for message failing with {}", error.code(), e);
                throw new DeadLetterFailedException(error, e);
            }
        }

        ExecutionStatus status = switch (error.category()) {
            case VALIDATION, CONTRACT -> ExecutionStatus.REJECTED;
            default -> ExecutionStatus.FAILED;
        };
        executionStore.finished(ex.record.finish(status, error.category().name(), error.code(),
                truncate(error.getMessage()), deadLettered, clock.instant()));
        log.warn("Message {}: category={}, code={}, deadLettered={}, errorReplied={}, reason={}",
                status, error.category(), error.code(), deadLettered, replied, error.getMessage());
        return new ProcessingResult.Failed(message.messageId(), message.correlationId(), ex.routeId, error,
                deadLettered, replied, errorReply);
    }

    private boolean publishReply(Execution ex, JsonNode replyBody, ExpressionScope scope) {
        ReplyDefinition reply = ex.route.reply();
        if (reply.connector() == null || reply.connector().isBlank()) {
            return false;
        }
        String destination = resolve(reply.destination(), reply.destinationExpression(), scope);
        String type = reply.messageType() != null ? reply.messageType() : ex.message.messageType();
        Map<String, String> headers = new LinkedHashMap<>(outboundHeaders(ex, type, reply.headers(), scope));
        headers.put(StandardHeaders.MESSAGE_ID, idGenerator.get());
        headers.put(StandardHeaders.CAUSATION_ID, ex.message.messageId());
        connectors.get(reply.connector()).deliver(new DeliveryRequest(ex.message, replyBody, destination, headers));
        return true;
    }

    private void deadLetter(Execution ex, IntegrationException error) {
        var dl = ex.route.deadLetter();
        Map<String, String> headers = new LinkedHashMap<>(ex.request.headers());
        headers.putAll(outboundHeaders(ex, ex.message.messageType(), Map.of(), null));
        headers.put(StandardHeaders.ERROR_CATEGORY, error.category().name());
        headers.put(StandardHeaders.ERROR_CODE, error.code());
        headers.put(StandardHeaders.ERROR_MESSAGE, truncate(error.getMessage()));
        connectors.get(dl.connector()).deliver(new DeliveryRequest(ex.message, ex.message.payload(),
                ex.request.body(), dl.destination(), headers));
    }

    private Map<String, String> outboundHeaders(Execution ex, String messageType, Map<String, String> configured,
                                                ExpressionScope scope) {
        IntegrationMessage message = ex.message;
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(StandardHeaders.MESSAGE_ID, message.messageId());
        headers.put(StandardHeaders.CORRELATION_ID, message.correlationId());
        putIfPresent(headers, StandardHeaders.CAUSATION_ID, message.causationId());
        putIfPresent(headers, StandardHeaders.MESSAGE_TYPE, messageType);
        putIfPresent(headers, StandardHeaders.SCHEMA_VERSION, message.schemaVersion());
        headers.put(StandardHeaders.SOURCE, definitions.serviceId());
        headers.put(StandardHeaders.CHANNEL, message.channelId());
        putIfPresent(headers, StandardHeaders.ROUTE, ex.routeId);
        putIfPresent(headers, StandardHeaders.IDEMPOTENCY_KEY, ex.idempotencyKey);
        if (scope != null) {
            configured.forEach((name, expression) ->
                    putIfPresent(headers, name, expressions.evaluateString(expression, scope)));
        }
        return headers;
    }

    private void validate(ValidationDefinition validation, IntegrationMessage message) {
        List<String> missing = new ArrayList<>();
        for (String header : validation.requiredHeaders()) {
            String value = message.header(header);
            if (value == null || value.isBlank()) {
                missing.add(header);
            }
        }
        if (!missing.isEmpty()) {
            throw new IntegrationException(ErrorCategory.CONTRACT, "MISSING_HEADERS",
                    "Required headers missing: " + missing, missing);
        }
        if (!validation.schemaVersions().isEmpty() && !validation.schemaVersions().contains(message.schemaVersion())) {
            throw new IntegrationException(ErrorCategory.CONTRACT, "UNSUPPORTED_SCHEMA_VERSION",
                    "Schema version '" + message.schemaVersion() + "' is not supported; accepted: "
                            + validation.schemaVersions());
        }
        if (validation.schema() != null && !validation.schema().isBlank()) {
            schemaValidator.validate(validation.schema(), message.payload());
        }
    }

    private String selectRoute(ChannelDefinition channel, IntegrationMessage message) {
        if (!channel.routes().isEmpty()) {
            var scope = ExpressionScope.of(message, null);
            for (var rule : channel.routes()) {
                if (expressions.matches(rule.when(), scope)) {
                    return rule.route();
                }
            }
        }
        if (channel.route() == null || channel.route().isBlank()) {
            throw new IntegrationException(ErrorCategory.ROUTING, "NO_ROUTE_MATCHED",
                    "No route matched on channel '" + message.channelId() + "'");
        }
        return channel.route();
    }

    private JsonNode parse(InboundRequest request, ChannelDefinition channel) {
        long size = request.body().length;
        if (size > channel.maxPayloadSize().toBytes()) {
            throw new IntegrationException(ErrorCategory.VALIDATION, "PAYLOAD_TOO_LARGE",
                    "Payload of " + size + " bytes exceeds the limit of " + channel.maxPayloadSize().toBytes());
        }
        if (size == 0) {
            return NullNode.getInstance();
        }
        try {
            return objectMapper.readTree(request.body());
        } catch (JacksonException e) {
            throw new IntegrationException(ErrorCategory.CONTRACT, "INVALID_JSON",
                    "Payload is not valid JSON: " + e.getOriginalMessage());
        }
    }

    private void authorize(InboundRequest request, ChannelDefinition channel) {
        if (!channel.allowedClients().isEmpty()
                && (request.clientId() == null || !channel.allowedClients().contains(request.clientId()))) {
            throw new IntegrationException(ErrorCategory.AUTHORIZATION, "CLIENT_NOT_ALLOWED",
                    "Client is not allowed to use channel '" + request.channelId() + "'");
        }
    }

    private IntegrationMessage envelope(InboundRequest request, ProcessingOptions options) {
        String messageId = idGenerator.get();
        String correlationId = firstNonBlank(request.header(StandardHeaders.CORRELATION_ID), messageId);
        String causationId = options.replayOf() != null ? options.replayOf()
                : request.header(StandardHeaders.CAUSATION_ID);
        return new IntegrationMessage(messageId, correlationId, causationId,
                request.header(StandardHeaders.MESSAGE_TYPE), request.header(StandardHeaders.SCHEMA_VERSION),
                firstNonBlank(request.header(StandardHeaders.SOURCE), request.clientId()), request.channelId(),
                request.clientId(), Instant.now(clock), request.headers(), NullNode.getInstance());
    }

    private String resolve(String literal, String expression, ExpressionScope scope) {
        if (expression != null && !expression.isBlank()) {
            String value = expressions.evaluateString(expression, scope);
            if (value != null && !value.isBlank()) {
                return value;
            }
        }
        return literal;
    }

    private JsonNode defaultErrorDocument(IntegrationMessage message, IntegrationException error) {
        ObjectNode doc = objectMapper.createObjectNode();
        doc.put("status", "FAILED");
        doc.put("messageId", message.messageId());
        doc.put("correlationId", message.correlationId());
        ObjectNode err = doc.putObject("error");
        err.put("category", error.category().name());
        err.put("code", error.code());
        err.put("message", error.getMessage());
        var details = err.putArray("details");
        error.details().forEach(details::add);
        return doc;
    }

    private static Map<String, Object> errorFields(IntegrationException error) {
        var map = new LinkedHashMap<String, Object>();
        map.put("category", error.category().name());
        map.put("code", error.code());
        map.put("message", error.getMessage());
        map.put("details", error.details());
        return map;
    }

    private Counter counter(String name, String routeId) {
        return Counter.builder(name).tag("route", String.valueOf(routeId)).register(meterRegistry);
    }

    private static String outcome(ProcessingResult result) {
        return switch (result) {
            case ProcessingResult.Completed c -> "completed";
            case ProcessingResult.Duplicate d -> "duplicate";
            case ProcessingResult.Failed f -> f.deadLettered() ? "dead-lettered" : "failed";
        };
    }

    private static <T> T withMdc(IntegrationMessage message, Supplier<T> action) {
        var previous = MDC.getCopyOfContextMap();
        MDC.put("messageId", message.messageId());
        MDC.put("correlationId", message.correlationId());
        MDC.put("channel", message.channelId());
        try {
            return action.get();
        } finally {
            if (previous == null) {
                MDC.clear();
            } else {
                MDC.setContextMap(previous);
            }
        }
    }

    private static void putIfPresent(Map<String, String> map, String key, String value) {
        if (value != null && !value.isBlank()) {
            map.put(key, value);
        }
    }

    private static String firstNonBlank(String first, String second) {
        return first != null && !first.isBlank() ? first : second;
    }

    private static String truncate(String value) {
        if (value == null) {
            return null;
        }
        return value.length() <= 1000 ? value : value.substring(0, 1000);
    }

    /** Mutable per-message processing state. */
    private static final class Execution {
        final InboundRequest request;
        final IntegrationMessage message;
        final String routeId;
        final RouteDefinition route;
        ExecutionRecord record;
        String idempotencyKey;

        Execution(InboundRequest request, IntegrationMessage message, String routeId, RouteDefinition route,
                  ExecutionRecord record) {
            this.request = request;
            this.message = message;
            this.routeId = routeId;
            this.route = route;
            this.record = record;
        }
    }
}
