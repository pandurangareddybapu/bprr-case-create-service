package com.bprr.integration.application.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import org.junit.jupiter.api.Test;

import com.bprr.integration.core.definition.ChannelDefinition;
import com.bprr.integration.core.definition.ConnectorDefinition;
import com.bprr.integration.core.definition.DeadLetterDefinition;
import com.bprr.integration.core.definition.DefinitionValidator;
import com.bprr.integration.core.definition.IdempotencyDefinition;
import com.bprr.integration.core.definition.IntegrationDefinitions;
import com.bprr.integration.core.definition.ReplyDefinition;
import com.bprr.integration.core.definition.RouteDefinition;
import com.bprr.integration.core.definition.TargetDefinition;
import com.bprr.integration.core.definition.TransformDefinition;
import com.bprr.integration.core.definition.ValidationDefinition;
import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;
import com.bprr.integration.core.message.InboundRequest;
import com.bprr.integration.core.pipeline.DeadLetterFailedException;
import com.bprr.integration.core.pipeline.MessageProcessor;
import com.bprr.integration.core.pipeline.ProcessingResult;
import com.bprr.integration.core.pipeline.ReplayService;
import com.bprr.integration.core.resilience.ConnectorRegistry;
import com.bprr.integration.core.spi.DeliveryRequest;
import com.bprr.integration.core.spi.DeliveryResult;
import com.bprr.integration.core.spi.ExecutionStatus;
import com.bprr.integration.core.spi.OutboundConnector;
import com.bprr.integration.core.spi.OutboundConnectorFactory;
import com.bprr.integration.core.support.InMemoryExecutionStore;
import com.bprr.integration.core.support.InMemoryIdempotencyStore;
import com.bprr.integration.mapping.JsonSchemaValidator;
import com.bprr.integration.mapping.SpelExpressionEngine;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import tools.jackson.databind.json.JsonMapper;

/** Pipeline behaviour with the real expression engine and schema validator and recording fake connectors. */
class MessageProcessorTest {

    private static final ConnectorDefinition.RetryDefinition NO_RETRY =
            new ConnectorDefinition.RetryDefinition(1, null, null, null, null);

    private final JsonMapper mapper = JsonMapper.builder().build();
    private final Clock clock = Clock.systemUTC();
    private final SpelExpressionEngine expressions = new SpelExpressionEngine(mapper, clock);
    private final JsonSchemaValidator schemas = new JsonSchemaValidator();
    private final InMemoryExecutionStore executions = new InMemoryExecutionStore(100);
    private final InMemoryIdempotencyStore idempotency = new InMemoryIdempotencyStore(clock);

    /** Connector name to recorded requests. */
    private final Map<String, List<DeliveryRequest>> sent = new LinkedHashMap<>();
    /** Connector name to behaviour. */
    private final Map<String, Function<DeliveryRequest, DeliveryResult>> behaviour = new LinkedHashMap<>();

    private MessageProcessor processor(Map<String, ChannelDefinition> channels, Map<String, RouteDefinition> routes) {
        var connectors = new LinkedHashMap<String, ConnectorDefinition>();
        for (String name : List.of("api", "priority-api", "replies", "dlq")) {
            connectors.put(name, new ConnectorDefinition("fake", true, null, NO_RETRY, null, null));
            behaviour.putIfAbsent(name, r -> DeliveryResult.of(null, Map.of()));
        }
        var definitions = new IntegrationDefinitions("test-service", channels, routes, connectors);
        var problems = new DefinitionValidator(expressions, schemas)
                .validate(definitions, Set.of("rest", "kafka"), Set.of("fake"));
        assertThat(problems).isEmpty();
        OutboundConnectorFactory factory = new OutboundConnectorFactory() {
            @Override
            public String type() {
                return "fake";
            }

            @Override
            public OutboundConnector create(String name, ConnectorDefinition definition) {
                return new OutboundConnector() {
                    @Override
                    public String name() {
                        return name;
                    }

                    @Override
                    public String type() {
                        return "fake";
                    }

                    @Override
                    public DeliveryResult deliver(DeliveryRequest request) {
                        sent.computeIfAbsent(name, n -> new ArrayList<>()).add(request);
                        return behaviour.get(name).apply(request);
                    }
                };
            }
        };
        var meters = new SimpleMeterRegistry();
        return new MessageProcessor(definitions, new ConnectorRegistry(definitions, List.of(factory), meters),
                expressions, schemas, idempotency, executions, mapper, ObservationRegistry.create(), meters, clock);
    }

    private static Map<String, ChannelDefinition> channel(String route) {
        return Map.of("in", new ChannelDefinition("rest", true, null, route, null, null, null));
    }

    private RouteDefinition requestReplyRoute(boolean retain) {
        return new RouteDefinition("test", "CaseCreateRequest",
                new ValidationDefinition("classpath:schemas/test-request.json", null, null),
                new IdempotencyDefinition(true, "headers['idempotency-key'] ?: payload.requestId", Duration.ofHours(1)),
                new TransformDefinition("payload", Map.of("externalReference", "payload.requestId"),
                        List.of("requestId")),
                List.of(new TargetDefinition("create", "api", null, "/cases", null, null,
                        Map.of("X-Tenant", "'t1'"), null)),
                new ReplyDefinition(true, "replies", "default-replies", "headers['kafka_replytopic']",
                        "CaseCreateResponse",
                        new TransformDefinition(null, Map.of("status", "'CREATED'", "caseId", "response?.id",
                                "requestId", "payload.requestId"), null),
                        null, true, Map.of("kafka_correlationId", "headers['kafka_correlationid']")),
                new DeadLetterDefinition("dlq", "requests.DLQ"), retain);
    }

    private static InboundRequest request(String json, Map<String, String> headers) {
        return new InboundRequest("in", json.getBytes(StandardCharsets.UTF_8), headers, "client-a", "test");
    }

    private static final String VALID = "{\"requestId\":\"r-1\",\"caseType\":\"COMPLAINT\",\"title\":\"Broken\"}";

    @Test
    void requestReplyHappyPath() {
        behaviour.put("api", r -> DeliveryResult.of(JsonMapper.builder().build()
                .readTree("{\"id\":\"case-42\"}"), Map.of("status", 201)));
        var processor = processor(channel("case"), Map.of("case", requestReplyRoute(false)));

        var result = processor.process(request(VALID, Map.of("kafka_replyTopic", "my-replies",
                "kafka_correlationId", "b64:AQID", "X-Correlation-Id", "corr-1")));

        assertThat(result).isInstanceOf(ProcessingResult.Completed.class);
        var completed = (ProcessingResult.Completed) result;
        assertThat(completed.correlationId()).isEqualTo("corr-1");
        assertThat(completed.reply()).isEqualTo(mapper.readTree(
                "{\"status\":\"CREATED\",\"caseId\":\"case-42\",\"requestId\":\"r-1\"}"));

        var apiCall = sent.get("api").getFirst();
        assertThat(apiCall.destination()).isEqualTo("/cases");
        assertThat(apiCall.body()).isEqualTo(mapper.readTree(
                "{\"caseType\":\"COMPLAINT\",\"title\":\"Broken\",\"externalReference\":\"r-1\"}"));
        assertThat(apiCall.headers()).containsEntry("x-correlation-id", "corr-1")
                .containsEntry("idempotency-key", "r-1").containsEntry("X-Tenant", "t1")
                .containsEntry("x-message-type", "CaseCreateRequest");

        var reply = sent.get("replies").getFirst();
        assertThat(reply.destination()).isEqualTo("my-replies");
        assertThat(reply.headers()).containsEntry("kafka_correlationId", "b64:AQID")
                .containsEntry("x-message-type", "CaseCreateResponse")
                .containsEntry("x-causation-id", result.messageId());
        assertThat(sent).doesNotContainKey("dlq");
        assertThat(executions.find(result.messageId()).orElseThrow().status()).isEqualTo(ExecutionStatus.COMPLETED);
    }

    @Test
    void replyFallsBackToDefaultDestination() {
        var processor = processor(channel("case"), Map.of("case", requestReplyRoute(false)));
        processor.process(request(VALID, Map.of()));
        assertThat(sent.get("replies").getFirst().destination()).isEqualTo("default-replies");
    }

    @Test
    void schemaViolationProducesErrorReplyAndDeadLetter() {
        var processor = processor(channel("case"), Map.of("case", requestReplyRoute(false)));
        String invalid = "{\"requestId\":\"r-2\",\"unexpected\":true}";

        var result = processor.process(request(invalid, Map.of("kafka_replyTopic", "my-replies")));

        var failed = (ProcessingResult.Failed) result;
        assertThat(failed.error().category()).isEqualTo(ErrorCategory.VALIDATION);
        assertThat(failed.deadLettered()).isTrue();
        assertThat(failed.errorReplied()).isTrue();
        assertThat(failed.errorReply().get("status").asString()).isEqualTo("FAILED");
        assertThat(failed.errorReply().get("error").get("code").asString()).isEqualTo("SCHEMA_VALIDATION_FAILED");
        assertThat(sent).doesNotContainKey("api");

        var dead = sent.get("dlq").getFirst();
        assertThat(dead.destination()).isEqualTo("requests.DLQ");
        assertThat(new String(dead.rawBody(), StandardCharsets.UTF_8)).isEqualTo(invalid);
        assertThat(dead.headers()).containsEntry("x-error-code", "SCHEMA_VALIDATION_FAILED")
                .containsEntry("kafka_replytopic", "my-replies");
        assertThat(executions.find(result.messageId()).orElseThrow().status()).isEqualTo(ExecutionStatus.REJECTED);
    }

    @Test
    void invalidJsonIsDeadLetteredUnchanged() {
        var processor = processor(channel("case"), Map.of("case", requestReplyRoute(false)));
        var result = (ProcessingResult.Failed) processor.process(request("{not json", Map.of()));
        assertThat(result.error().code()).isEqualTo("INVALID_JSON");
        assertThat(new String(sent.get("dlq").getFirst().rawBody(), StandardCharsets.UTF_8)).isEqualTo("{not json");
        assertThat(result.errorReply().get("requestId")).isNull();
    }

    @Test
    void downstreamFailureReleasesIdempotencyKeySoRedeliveryWorks() {
        behaviour.put("api", r -> {
            throw new IntegrationException(ErrorCategory.TRANSIENT, "HTTP_503", "down");
        });
        var processor = processor(channel("case"), Map.of("case", requestReplyRoute(false)));

        var first = (ProcessingResult.Failed) processor.process(request(VALID, Map.of()));
        assertThat(first.error().code()).isEqualTo("HTTP_503");
        assertThat(executions.find(first.messageId()).orElseThrow().status()).isEqualTo(ExecutionStatus.FAILED);

        behaviour.put("api", r -> DeliveryResult.of(null, Map.of()));
        assertThat(processor.process(request(VALID, Map.of()))).isInstanceOf(ProcessingResult.Completed.class);
    }

    @Test
    void duplicatesAreDetectedAndNotDeliveredTwice() {
        var processor = processor(channel("case"), Map.of("case", requestReplyRoute(false)));
        var first = processor.process(request(VALID, Map.of()));
        var second = processor.process(request(VALID, Map.of()));

        assertThat(second).isInstanceOfSatisfying(ProcessingResult.Duplicate.class,
                d -> assertThat(d.originalMessageId()).isEqualTo(first.messageId()));
        assertThat(sent.get("api")).hasSize(1);
        assertThat(executions.find(second.messageId()).orElseThrow().status()).isEqualTo(ExecutionStatus.DUPLICATE);
    }

    @Test
    void contentBasedRoutingSelectsTargets() {
        var route = new RouteDefinition(null, null, null, null, null, List.of(
                new TargetDefinition("priority", "priority-api", "payload.priority == 'HIGH'", null, null, null, null,
                        null),
                new TargetDefinition("normal", "api", "payload.priority != 'HIGH'", null, null, null, null, null)),
                ReplyDefinition.DISABLED, null, null);
        var processor = processor(channel("r"), Map.of("r", route));

        processor.process(request("{\"priority\":\"HIGH\"}", Map.of()));
        processor.process(request("{\"priority\":\"LOW\"}", Map.of()));

        assertThat(sent.get("priority-api")).hasSize(1);
        assertThat(sent.get("api")).hasSize(1);
    }

    @Test
    void conditionalChannelRoutes() {
        var a = new RouteDefinition(null, null, null, null, null,
                List.of(new TargetDefinition(null, "api", null, null, null, null, null, null)),
                ReplyDefinition.DISABLED, null, null);
        var b = new RouteDefinition(null, null, null, null, null,
                List.of(new TargetDefinition(null, "priority-api", null, null, null, null, null, null)),
                ReplyDefinition.DISABLED, null, null);
        var channels = Map.of("in", new ChannelDefinition("rest", true, null, "a",
                List.of(new ChannelDefinition.ConditionalRoute("headers['x-message-type'] == 'B'", "b")), null,
                null));
        var processor = processor(channels, Map.of("a", a, "b", b));

        assertThat(processor.process(request("{}", Map.of("X-Message-Type", "B"))).routeId()).isEqualTo("b");
        assertThat(processor.process(request("{}", Map.of())).routeId()).isEqualTo("a");
    }

    @Test
    void requiredHeadersAndSchemaVersions() {
        var route = new RouteDefinition(null, null, new ValidationDefinition(null, List.of("X-Source"), List.of("1",
                "2")), null, null, List.of(new TargetDefinition(null, "api", null, null, null, null, null, null)),
                ReplyDefinition.DISABLED, null, null);
        var processor = processor(channel("r"), Map.of("r", route));

        assertThat(((ProcessingResult.Failed) processor.process(request("{}", Map.of("x-schema-version", "1"))))
                .error().code()).isEqualTo("MISSING_HEADERS");
        assertThat(((ProcessingResult.Failed) processor.process(request("{}", Map.of("x-source", "a",
                "x-schema-version", "3")))).error().code()).isEqualTo("UNSUPPORTED_SCHEMA_VERSION");
        assertThat(processor.process(request("{}", Map.of("x-source", "a", "x-schema-version", "2"))))
                .isInstanceOf(ProcessingResult.Completed.class);
    }

    @Test
    void channelLevelGuards() {
        var route = requestReplyRoute(false);
        var channels = Map.of("in", new ChannelDefinition("rest", true, null, "case", null, Set.of("client-b"),
                org.springframework.util.unit.DataSize.ofBytes(10)));
        var processor = processor(channels, Map.of("case", route));

        assertThatThrownBy(() -> processor.process(request(VALID, Map.of())))
                .isInstanceOfSatisfying(IntegrationException.class,
                        e -> assertThat(e.code()).isEqualTo("CLIENT_NOT_ALLOWED"));
        assertThatThrownBy(() -> processor.process(new InboundRequest("unknown", new byte[0], Map.of(), null, "t")))
                .isInstanceOfSatisfying(IntegrationException.class,
                        e -> assertThat(e.code()).isEqualTo("UNKNOWN_CHANNEL"));

        var sized = processor(Map.of("in", new ChannelDefinition("rest", true, null, "case", null, null,
                org.springframework.util.unit.DataSize.ofBytes(10))), Map.of("case", route));
        assertThat(((ProcessingResult.Failed) sized.process(request(VALID, Map.of()))).error().code())
                .isEqualTo("PAYLOAD_TOO_LARGE");
    }

    @Test
    void deadLetterFailureIsSurfacedSoTheTransportDoesNotAcknowledge() {
        behaviour.put("api", r -> {
            throw new IntegrationException(ErrorCategory.PERMANENT, "HTTP_400", "bad");
        });
        behaviour.put("dlq", r -> {
            throw new IntegrationException(ErrorCategory.TRANSIENT, "BROKER_UNAVAILABLE", "down");
        });
        var processor = processor(channel("case"), Map.of("case", requestReplyRoute(false)));
        assertThatThrownBy(() -> processor.process(request(VALID, Map.of())))
                .isInstanceOf(DeadLetterFailedException.class);
    }

    @Test
    void replayReprocessesRetainedPayloadBypassingIdempotency() {
        var processor = processor(channel("case"), Map.of("case", requestReplyRoute(true)));
        var first = processor.process(request(VALID, Map.of("X-Correlation-Id", "corr-9")));

        var replayed = new ReplayService(processor, executions).replay(first.messageId(), "operator");

        assertThat(replayed).isInstanceOf(ProcessingResult.Completed.class);
        assertThat(replayed.correlationId()).isEqualTo("corr-9");
        assertThat(sent.get("api")).hasSize(2);
        assertThat(sent.get("api").get(1).headers()).containsEntry("x-causation-id", first.messageId());
    }

    @Test
    void replayWithoutRetainedPayloadIsRefused() {
        var processor = processor(channel("case"), Map.of("case", requestReplyRoute(false)));
        var first = processor.process(request(VALID, Map.of()));
        assertThatThrownBy(() -> new ReplayService(processor, executions).replay(first.messageId(), "op"))
                .isInstanceOfSatisfying(IntegrationException.class,
                        e -> assertThat(e.code()).isEqualTo("PAYLOAD_NOT_RETAINED"));
    }

    @Test
    void validatorReportsAllConfigurationProblems() {
        var route = new RouteDefinition(null, null, new ValidationDefinition("classpath:missing.json", null, null),
                null, new TransformDefinition(null, Map.of("a", "payload.("), null),
                List.of(new TargetDefinition(null, "nope", "x ==", null, null, null, null, null)),
                new ReplyDefinition(true, "ghost", null, null, null, null, null, null, null), null, null);
        var definitions = new IntegrationDefinitions("s",
                Map.of("in", new ChannelDefinition("ftp", true, null, "missing-route", null, null, null)),
                Map.of("r", route), Map.of("c", new ConnectorDefinition("smtp", true, null, null, null, null)));
        List<String> problems = new DefinitionValidator(expressions, schemas)
                .validate(definitions, Set.of("rest"), Set.of("http"));
        assertThat(problems).hasSize(8).anyMatch(p -> p.contains("unknown route 'missing-route'"))
                .anyMatch(p -> p.contains("Schema not found")).anyMatch(p -> p.contains("unknown connector 'nope'"))
                .anyMatch(p -> p.contains("'smtp'")).anyMatch(p -> p.contains("'ftp'"))
                .anyMatch(p -> p.contains("invalid expression 'payload.('"))
                .anyMatch(p -> p.contains("invalid expression 'x =='"))
                .anyMatch(p -> p.contains("unknown connector 'ghost'"));
    }
}
