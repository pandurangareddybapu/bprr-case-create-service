# Architecture

## 1. Position and boundary

The service is a separately deployable integration capability. It sits between requesting applications and the
systems that own the data. It owns **technical mediation only**: connectivity, contract validation, idempotency,
transformation, routing, reliable delivery and observability. Business records, rules and workflows stay with the
owning applications. This service is not a system of record.

```
Requestors (App A, App B, partners)
      │  REST /api/v1/inbound/{channel} · webhooks /api/v1/webhooks/{channel} · Kafka topics
      ▼
┌──────────────────────────── integration-application ────────────────────────────┐
│ integration-api            integration-connector-kafka (inbound)                │
│        └──────────────┬──────────────┘                                          │
│                       ▼                                                         │
│              integration-core: MessageProcessor (pipeline)                      │
│   channel → route selection → idempotency → validation → transform              │
│          → targets → reply → (failure) error reply + dead letter                │
│        ports: ExpressionEngine · SchemaValidator · OutboundConnector ·          │
│               IdempotencyStore · ExecutionStore                                 │
│                       ▼ adapters                                                │
│ integration-mapping   integration-connector-http/kafka   integration-persistence │
└─────────────────────────────────────────────────────────────────────────────────┘
      ▼                                   ▼                         ▼
Systems of record (HTTP)          Reply/event topics (Kafka)   PostgreSQL (operational metadata)
```

The modules follow ports and adapters (hexagonal architecture). Consumers only see network contracts. Vendor SDKs
(Kafka clients, HTTP clients, JDBC) are isolated in adapter modules. `CoreArchitectureTest` and
`ModuleArchitectureTest` enforce this.

## 2. Processing pipeline

`MessageProcessor` is the only engine. The definitions decide which steps run for each message:

1. **Channel guard**: the channel exists and is enabled, the client is in `allowed-clients`, the size is within
   `max-payload-size`.
2. **Envelope**: the service builds an `IntegrationMessage` with a generated `messageId` and a `correlationId` (taken
   from `X-Correlation-Id` or generated). It also carries the causation id, message type, schema version, source,
   lower-cased headers and the JSON payload.
3. **Route selection**: the channel's ordered `routes[].when` conditions are checked first, then the default `route`.
4. **Idempotency**: the service claims the key (default `idempotency-key` header) per route, atomically. Duplicates
   return `DUPLICATE` and are not delivered again. If processing fails, the claim is released so a redelivery or
   replay can succeed.
5. **Validation**: required headers, accepted `x-schema-version` values, then the JSON Schema.
6. **Transform**: a declarative mapping (`base`, ordered `fields`, `remove`).
7. **Targets**: each target whose `when` holds is delivered through a *resilient connector*. A connector has bounded
   retries with exponential back-off and jitter, a circuit breaker and a bulkhead. Each connector has its own
   instances of these.
8. **Reply**: a success document mapped from `payload`, `body` and `response`. It is published through the reply
   connector, and for REST it is also returned as the HTTP body.
9. **Failure**: the error is classified, then the service sends an error reply (if configured) and dead-letters the
   **original bytes** with `x-error-*` headers. The execution is recorded as `REJECTED` (contract or validation) or
   `FAILED`.

### Error classification

| Category | Retried | Typical source | REST status |
|---|---|---|---|
| VALIDATION | no | schema, size | 422 (413 for size) |
| CONTRACT | no | invalid JSON, missing headers, unsupported version, mapping | 400 |
| ROUTING | no | unknown channel / no matching route or target | 404 |
| AUTHENTICATION | no | downstream 401, bad webhook signature | 502 / 401 |
| AUTHORIZATION | no | client not allowed, downstream 403 | 403 |
| PERMANENT | no | downstream 4xx | 502 |
| TRANSIENT | yes | timeouts, 5xx, broker unavailable, open circuit | 503 |
| THROTTLING | yes | 429, bulkhead full | 503 |

The circuit breaker counts only retryable failures. Invalid requests therefore never open the circuit of a healthy
dependency.

## 3. Delivery guarantees

* **At-least-once.** Kafka offsets are committed per record, and only after the pipeline finishes. Downstream
  systems receive `x-message-id` and `idempotency-key` headers so they can de-duplicate. The service does not claim
  exactly-once delivery across systems.
* **Kafka acknowledgement policy.** A failure that the route handled (dead-lettered, or answered with an error reply)
  is acknowledged. Any other failure is retried by the listener container with back-off. Non-retryable failures skip
  those retries. The message then goes to the channel's container-level DLT (`<topic>.DLT`). If dead-lettering itself
  fails, the record is not acknowledged.
* **Ordering.** The service keeps per-partition order on consumption. The outbound Kafka key defaults to the
  correlation id, so the messages of one conversation stay ordered.
* **Multiple targets.** Targets run in sequence. If a later target fails, the message fails and replay re-delivers
  earlier targets too. Those targets must be idempotent, which the headers above make possible.

## 4. Security model

* **Inbound callers.** OAuth2 JWT resource server (default): the client id is taken from `azp`, then `client_id`,
  then `sub`. API keys are an alternative: keys come from the secret manager and are compared as SHA-256 digests in
  constant time. Webhooks use per-channel HMAC signatures. Credential headers are never passed into the pipeline.
* **Outbound identities.** Each connector is configured separately: OAuth2 client credentials, bearer, API key or
  basic. Configuration only holds `${...}` references; the values come from the environment or the secret manager.
* **Admin API and actuator** (except health and info) require `integration.security.admin-authority`. Replays are
  written to the `integration.audit` logger.
* **Expressions** run in a restricted SpEL `SimpleEvaluationContext`: read-only, with no type references, no
  constructors and no bean access.
* **Payload retention** is opt-in per route. Retained payloads are encrypted with AES-256-GCM and the key id is stored
  for rotation. Records are purged after `execution-retention`.

## 5. Operational data

See `V1__integration_operational_schema.sql`. Tables: `integration_execution` (technical metadata only),
`integration_payload` (encrypted, opt-in), `integration_idempotency`. Housekeeping deletes are idempotent and safe to
run on every replica.

## 6. Scaling

The API is stateless, and the Kafka consumers scale with partitions (`concurrency` per channel and per replica).
Idempotency and execution state live in PostgreSQL, so the service is safe with any number of replicas. Each
connector has its own producer or HTTP client, bulkhead and circuit breaker, so a slow integration cannot starve
another. A resource-heavy integration can run as a separate deployment of the same image with a different
`INTEGRATION_CONFIG_FILE`.

## 7. Architecture decision records

**ADR-1: Configuration-driven pipeline instead of code per integration.** The requirement is that reuse needs only
configuration changes. One pipeline with declarative steps, start-up validation of the whole configuration, and
pluggable connector SPIs gives that. The trade-off is that complex orchestration is out of scope on purpose (no
enterprise-service-bus sprawl).

**ADR-2: A focused pipeline instead of Spring Integration flows.** The flows are a fixed sequence of mediation steps,
so a small purpose-built pipeline is easier to read, test and observe than dynamically registered Spring Integration
flows. Spring Integration 7 is still a good fit for future file/SFTP adapters. Those can be added as a connector
module without touching the core.

**ADR-3: SpEL in a restricted context for mapping and routing.** It is already part of Spring, it is expressive
enough for field mapping and conditions, and sandboxing it is straightforward. Strict null semantics apply: use
`?.` for optional objects (`response?.id`). Missing map keys evaluate to `null`.

**ADR-4: JSON Schema (networknt, Jackson 3) for contracts.** Schemas are referenced by location
(`classpath:` / `file:`), so new contracts can be mounted without a rebuild.

**ADR-5: Spring Framework 7 core retry plus Resilience4j circuit breaker.** Retry uses the framework's built-in
`RetryTemplate`. Resilience4j is used only for the circuit breaker; Spring Cloud is not needed. The bulkhead is a fair
semaphore.

**ADR-6: Each Kafka channel and connector owns its client.** Clients are built from Boot's Kafka configuration plus
per-item overrides. This isolates workloads and makes multi-cluster integrations a configuration concern.

## 8. Assumptions and open points

* **Case target system.** The case creation flow forwards to a case management HTTP API (`POST /cases`, configurable
  through `CASE_API_BASE_URL`) and returns its response under `case`. The request schema
  `case-create-request.v1.json` is a placeholder technical contract. Replace both with the agreed contracts; this
  needs configuration only.
* **Payload formats.** JSON only today. XML, CSV, Avro and Protobuf would be added as payload codecs and validators
  behind the same ports.
* **Not implemented yet** (add as adapter modules when the integration inventory requires them): SFTP/FTP and batch
  (Spring Batch 6), SOAP (Spring WS 5), AMQP, and a transactional outbox (the pipeline publishes synchronously and
  waits for broker acknowledgement).
* **Configuration changes** take effect on restart or rolling deployment. There is no hot reload, by design, so every
  change goes through start-up validation.
