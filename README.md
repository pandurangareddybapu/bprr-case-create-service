# bprr-java-case-integration-service — Inbound Integration Service

A standalone, **configuration-driven** inbound integration service (Java 25, Spring Boot 4.2, Spring Framework 7).
Other applications call it (REST, webhooks) or publish to it (Kafka). It validates, de-duplicates, transforms and
routes each message to the systems that own the data, then replies to the requestor — for example, it consumes
case creation requests from Kafka and sends the case details back to the requestor on Kafka.

The service is **reusable**. Every integration is declared in YAML: channels, routes, connectors and schemas.
You add or change an integration by changing configuration, not code.

```
 Requesting apps ──REST /api/v1/inbound/{channel}──┐
 Partners/SaaS ──webhook /api/v1/webhooks/{channel}─┤      ┌───────────── Inbound Integration Service ─────────────┐
 Event producers ──Kafka topic(s)───────────────────┴────▶ │ channel → route → validate → idempotency → transform  │
                                                           │        → targets (http / kafka …) → reply → DLQ       │
                                                           └──────┬──────────────────────────────┬────────────────┘
                                                                  ▼                              ▼
                                                    Systems of record (HTTP APIs)     Reply / event topics (Kafka)
```

## What this service owns, and what it doesn't

| Owns (technical mediation) | Does **not** own |
|---|---|
| Connectivity, protocol adaptation, request/reply | Business records (cases, customers, orders…) |
| Contract validation (JSON Schema), header/version checks | Business rules, workflows, decisions |
| Idempotency, retries, circuit breakers, bulkheads, DLQ, replay | Being a source of truth for exchanged data |
| Execution tracking, metrics, traces, audit | Other applications' databases or entities |

## Modules

| Module | Purpose |
|---|---|
| `integration-core` | Domain-neutral core: message envelope, definitions, ports/SPI, pipeline, resilience. No transport/vendor types (enforced by ArchUnit). |
| `integration-mapping` | SpEL expression engine (restricted, read-only) and JSON Schema validation. |
| `integration-connector-kafka` | Kafka inbound channels (one listener container per configured channel) and the outbound `kafka` connector. |
| `integration-connector-http` | Outbound `http` connector (RestClient) with none / bearer / api-key / basic / OAuth2 client-credentials auth. |
| `integration-persistence` | Operational metadata only: executions, idempotency keys, optional encrypted payloads (PostgreSQL + Flyway). |
| `integration-api` | Generic inbound REST/webhook endpoints, admin API, boundary security, RFC 9457 errors. |
| `integration-application` | The Spring Boot runtime plus the shipped integration configuration. |

A connector module plugs in through `OutboundConnectorFactory` / `InboundChannelAdapter` and Spring Boot
auto-configuration. To add a new protocol (SFTP, SOAP, AMQP…) you add a module; the core does not change.

## Quick start (local)

Prerequisites: JDK 25, and Docker if you want a local Kafka/PostgreSQL.

```bash
docker compose up -d kafka
```

```bash
./mvnw -q install -DskipTests
```

```bash
./mvnw -pl integration-application spring-boot:run -Dspring-boot.run.profiles=local
```

The `local` profile uses the in-memory operational store and API-key security (`X-API-Key: local-dev-key-change-me`).

Call the REST channel synchronously. This needs a case management API at `CASE_API_BASE_URL` (default
`http://localhost:8081`):

```bash
curl -s -X POST localhost:8080/api/v1/inbound/case-create-rest \
  -H 'X-API-Key: local-dev-key-change-me' -H 'Content-Type: application/json' \
  -H 'X-Correlation-Id: demo-1' \
  -d '{"requestId":"r-1","caseType":"COMPLAINT","title":"Device broken","priority":"HIGH"}'
```

Kafka request/reply: publish the same JSON to `bprr.case.create.request.v1`. Set a `kafka_replyTopic` header (Spring
`ReplyingKafkaTemplate` sets it for you) or `x-reply-to`. The reply goes to that topic, or by default to
`bprr.case.create.response.v1`. It carries the request's `kafka_correlationId` and `x-correlation-id`.

## Adding an integration (configuration only)

1. Write the contract as a JSON Schema.
2. Declare a **channel** (where messages arrive), a **route** (what happens) and any new **connectors** (where they go).
3. Supply the file: commit it under `integration-application/src/main/resources/integrations/`, or mount it at runtime
   through `INTEGRATION_CONFIG_FILE` (for example a Kubernetes ConfigMap). The mounted file needs no rebuild.
4. Restart or roll the deployment. Invalid configuration stops start-up and lists **every** problem: unknown
   routes or connectors, invalid expressions, missing schemas, and so on.

See [docs/configuration-reference.md](docs/configuration-reference.md) for the full reference and examples, and
`config/integrations.example.yml` for a webhook example.

## Build and test

```bash
./mvnw verify
```

There are 64 automated tests: unit tests (mapping, resilience, idempotency, pipeline), JDBC tests against the real
Flyway migration, HTTP connector tests against a stub server, and end-to-end tests. The end-to-end tests use embedded
Kafka, a stub case API, H2 in PostgreSQL mode and API-key security. Architecture tests stop vendor code from leaking
into the core.

## Documentation

- [docs/architecture.md](docs/architecture.md): service boundary, design, delivery guarantees, ADRs, assumptions
- [docs/configuration-reference.md](docs/configuration-reference.md): channels, routes, connectors, expressions, security
- [docs/operations.md](docs/operations.md): deployment, monitoring, alerts, DLQ and replay runbook
