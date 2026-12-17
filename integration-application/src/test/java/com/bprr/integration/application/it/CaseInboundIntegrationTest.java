package com.bprr.integration.application.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import com.sun.net.httpserver.HttpServer;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * End-to-end test of the shipped case integration configuration: embedded Kafka, a stub case management API,
 * H2 (PostgreSQL mode) with the real Flyway migration, API-key security.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {"bprr.case.create.request.v1", "bprr.case.create.response.v1",
        "bprr.case.create.request.v1.DLQ", "bprr.case.create.request.v1.DLT", "it.replies"})
class CaseInboundIntegrationTest {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final List<String> CASE_API_REQUESTS = new CopyOnWriteArrayList<>();
    private static final AtomicInteger CASE_API_FAILURES_TO_RETURN = new AtomicInteger();
    private static final HttpServer CASE_API = startCaseApi();

    @LocalServerPort
    int port;

    @Autowired
    EmbeddedKafkaBroker broker;

    private final HttpClient http = HttpClient.newHttpClient();

    private static HttpServer startCaseApi() {
        try {
            var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            var counter = new AtomicInteger();
            server.createContext("/cases", exchange -> {
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                CASE_API_REQUESTS.add(body);
                int status = 201;
                String response;
                if (CASE_API_FAILURES_TO_RETURN.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                    status = 503;
                    response = "{\"error\":\"unavailable\"}";
                } else {
                    String ref = MAPPER.readTree(body).path("externalReference").asString();
                    response = "{\"id\":\"CASE-" + counter.incrementAndGet() + "\",\"status\":\"OPEN\","
                            + "\"externalReference\":\"" + ref + "\"}";
                }
                byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(status, bytes.length);
                exchange.getResponseBody().write(bytes);
                exchange.close();
            });
            server.start();
            return server;
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    @AfterAll
    static void stopCaseApi() {
        CASE_API.stop(0);
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("CASE_API_BASE_URL", () -> "http://127.0.0.1:" + CASE_API.getAddress().getPort());
    }

    private static String request(String requestId) {
        return "{\"requestId\":\"" + requestId + "\",\"caseType\":\"COMPLAINT\",\"title\":\"Device broken\","
                + "\"priority\":\"HIGH\"}";
    }

    private void send(String topic, String value, Map<String, byte[]> headers) {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(props)) {
            var record = new ProducerRecord<String, String>(topic, null, "key", value);
            headers.forEach((k, v) -> record.headers().add(k, v));
            producer.send(record).get();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private List<ConsumerRecord<String, String>> poll(String topic, int expected) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        var records = new ArrayList<ConsumerRecord<String, String>>();
        try (var consumer = new KafkaConsumer<String, String>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + 30_000;
            while (records.size() < expected && System.currentTimeMillis() < deadline) {
                consumer.poll(Duration.ofMillis(250)).forEach(records::add);
            }
        }
        return records;
    }

    private static ConsumerRecord<String, String> byRequestId(List<ConsumerRecord<String, String>> records,
                                                              String requestId) {
        return records.stream().filter(r -> requestId.equals(MAPPER.readTree(r.value()).path("requestId").asString()))
                .findFirst().orElseThrow(() -> new AssertionError("No reply for " + requestId + " in " + records));
    }

    private HttpResponse<String> post(String path, String body, Map<String, String> headers) throws Exception {
        var builder = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        headers.forEach(builder::header);
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path, String apiKey) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("X-API-Key", apiKey).GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void kafkaRequestReplyCreatesCaseAndRepliesToRequestor() {
        byte[] correlation = {1, 2, 3, (byte) 0xFF};
        send("bprr.case.create.request.v1", request("kafka-1"), Map.of(
                "kafka_replyTopic", "it.replies".getBytes(StandardCharsets.UTF_8),
                "kafka_correlationId", correlation,
                "X-Correlation-Id", "corr-kafka-1".getBytes(StandardCharsets.UTF_8)));

        var reply = byRequestId(poll("it.replies", 1), "kafka-1");
        JsonNode body = MAPPER.readTree(reply.value());
        assertThat(body.path("status").asString()).isEqualTo("CREATED");
        assertThat(body.path("correlationId").asString()).isEqualTo("corr-kafka-1");
        assertThat(body.path("case").path("id").asString()).startsWith("CASE-");
        assertThat(reply.headers().lastHeader("kafka_correlationId").value()).isEqualTo(correlation);
        assertThat(new String(reply.headers().lastHeader("x-message-type").value())).isEqualTo("CaseCreateResponse");

        String sentToCaseApi = CASE_API_REQUESTS.stream().filter(r -> r.contains("kafka-1")).findFirst().orElseThrow();
        JsonNode caseRequest = MAPPER.readTree(sentToCaseApi);
        assertThat(caseRequest.path("externalReference").asString()).isEqualTo("kafka-1");
        assertThat(caseRequest.has("requestId")).isFalse();
    }

    @Test
    void invalidKafkaRequestGetsErrorReplyAndIsDeadLettered() {
        String invalid = "{\"requestId\":\"bad-1\",\"title\":\"\"}";
        send("bprr.case.create.request.v1", invalid, Map.of(
                "kafka_replyTopic", "it.replies".getBytes(StandardCharsets.UTF_8)));

        var reply = MAPPER.readTree(byRequestId(poll("it.replies", 1), "bad-1").value());
        assertThat(reply.path("status").asString()).isEqualTo("FAILED");
        assertThat(reply.path("error").path("category").asString()).isEqualTo("VALIDATION");
        assertThat(reply.path("error").path("details").size()).isGreaterThan(0);

        var dead = poll("bprr.case.create.request.v1.DLQ", 1).stream()
                .filter(r -> r.value().contains("bad-1")).findFirst().orElseThrow();
        assertThat(dead.value()).isEqualTo(invalid);
        assertThat(new String(dead.headers().lastHeader("x-error-code").value()))
                .isEqualTo("SCHEMA_VALIDATION_FAILED");
    }

    @Test
    void restChannelRequiresAuthenticationAndRepliesSynchronously() throws Exception {
        assertThat(post("/api/v1/inbound/case-create-rest", request("rest-1"), Map.of()).statusCode())
                .isEqualTo(401);
        assertThat(post("/api/v1/inbound/case-create-rest", request("rest-1"),
                Map.of("X-API-Key", "wrong")).statusCode()).isEqualTo(401);

        var response = post("/api/v1/inbound/case-create-rest", request("rest-1"),
                Map.of("X-API-Key", "test-key-app-a", "X-Correlation-Id", "corr-rest-1"));
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("X-Correlation-Id")).contains("corr-rest-1");
        var body = MAPPER.readTree(response.body());
        assertThat(body.path("status").asString()).isEqualTo("CREATED");
        assertThat(body.path("case").path("externalReference").asString()).isEqualTo("rest-1");

        var duplicate = post("/api/v1/inbound/case-create-rest", request("rest-1"),
                Map.of("X-API-Key", "test-key-app-a"));
        assertThat(duplicate.statusCode()).isEqualTo(200);
        assertThat(MAPPER.readTree(duplicate.body()).path("status").asString()).isEqualTo("DUPLICATE");
        assertThat(CASE_API_REQUESTS.stream().filter(r -> r.contains("\"rest-1\"")).count()).isEqualTo(1);
    }

    @Test
    void restValidationErrorsAreProblemDetails() throws Exception {
        var response = post("/api/v1/inbound/case-create-rest", "{\"requestId\":\"x\"}",
                Map.of("X-API-Key", "test-key-app-a"));
        assertThat(response.statusCode()).isEqualTo(422);
        assertThat(response.headers().firstValue("Content-Type")).hasValueSatisfying(
                v -> assertThat(v).startsWith("application/problem+json"));
        var problem = MAPPER.readTree(response.body());
        assertThat(problem.path("code").asString()).isEqualTo("SCHEMA_VALIDATION_FAILED");
        assertThat(problem.path("deadLettered").asBoolean()).isTrue();

        assertThat(post("/api/v1/inbound/case-create-kafka", "{}", Map.of("X-API-Key", "test-key-app-a"))
                .statusCode()).as("kafka channels are not reachable over REST").isEqualTo(404);
        assertThat(post("/api/v1/inbound/case-create-rest", "{oops", Map.of("X-API-Key", "test-key-app-a"))
                .statusCode()).isEqualTo(400);
    }

    @Test
    void transientDownstreamFailuresAreRetried() throws Exception {
        CASE_API_FAILURES_TO_RETURN.set(2);
        var response = post("/api/v1/inbound/case-create-rest", request("retry-1"),
                Map.of("X-API-Key", "test-key-app-a"));
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(CASE_API_REQUESTS.stream().filter(r -> r.contains("\"retry-1\"")).count()).isEqualTo(3);
    }

    @Test
    void adminApiIsProtectedAndSupportsReplay() throws Exception {
        assertThat(get("/api/v1/admin/integrations", "test-key-app-a").statusCode()).isEqualTo(403);

        var overview = get("/api/v1/admin/integrations", "test-key-ops");
        assertThat(overview.statusCode()).isEqualTo(200);
        var doc = MAPPER.readTree(overview.body());
        assertThat(doc.path("channels").path("case-create-kafka").path("status").asString()).isEqualTo("RUNNING");
        assertThat(doc.path("connectors").path("case-management-api").path("circuitBreaker").asString())
                .isEqualTo("CLOSED");
        assertThat(overview.body()).doesNotContain("test-key");

        var created = post("/api/v1/inbound/case-create-rest", request("replay-1"),
                Map.of("X-API-Key", "test-key-app-a"));
        String messageId = created.headers().firstValue("X-Message-Id").orElseThrow();

        var execution = MAPPER.readTree(get("/api/v1/admin/executions/" + messageId, "test-key-ops").body());
        assertThat(execution.path("status").asString()).isEqualTo("COMPLETED");
        assertThat(execution.path("clientId").asString()).isEqualTo("app-a");

        var replay = post("/api/v1/admin/executions/" + messageId + "/replay", "",
                Map.of("X-API-Key", "test-key-ops"));
        assertThat(replay.statusCode()).isEqualTo(200);
        assertThat(MAPPER.readTree(replay.body()).path("outcome").asString()).isEqualTo("COMPLETED");
        assertThat(CASE_API_REQUESTS.stream().filter(r -> r.contains("\"replay-1\"")).count()).isEqualTo(2);
    }

    @Test
    void healthAndMetricsAreExposed() throws Exception {
        var health = http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port
                + "/actuator/health/readiness")).GET().build(), HttpResponse.BodyHandlers.ofString());
        assertThat(health.statusCode()).isEqualTo(200);
        assertThat(get("/actuator/prometheus", "test-key-app-a").statusCode()).isEqualTo(403);
        post("/api/v1/inbound/case-create-rest", request("metrics-1"), Map.of("X-API-Key", "test-key-app-a"));
        var metrics = get("/actuator/prometheus", "test-key-ops");
        assertThat(metrics.statusCode()).isEqualTo(200);
        assertThat(metrics.body()).contains("integration_message_seconds_count")
                .contains("integration_connector_calls_seconds_count");
    }
}
