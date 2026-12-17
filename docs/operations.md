# Operations runbook

## Deployment

* Image: `docker build -t inbound-integration-service .` builds a multi-stage, non-root image on a JRE 25 base with
  layered jars.
* Mount the integration definitions at `/app/config/integrations.yml` (`INTEGRATION_CONFIG_FILE`) and any schemas
  they reference (for example `/app/config/schemas/`).
* Probes: `/actuator/health/liveness` and `/actuator/health/readiness`. Shutdown is graceful (30 s per phase): Kafka
  containers stop first, and in-flight records finish before producers close.
* Database migrations run at start-up with Flyway (history table `integration_schema_history`).

| Environment variable | Purpose |
|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka cluster |
| `DB_URL`, `DB_USERNAME`, `DB_PASSWORD` | PostgreSQL (operational metadata) |
| `INTEGRATION_SECURITY_MODE` | `oauth2` (default) or `api-key` |
| `SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_ISSUER_URI` | Token issuer for inbound callers |
| `INTEGRATION_PAYLOAD_KEY` | Base64 AES-256 key, only needed if a route retains payloads |
| `CASE_API_BASE_URL`, `CASE_API_AUTH_TYPE`, `CASE_API_TOKEN` | Case management API connector |
| `MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT` | OTLP trace export |
| `OTLP_METRICS_ENABLED`, `OTLP_METRICS_URL` | Optional OTLP metrics push (Prometheus scrape is always available) |
| `LOG_FORMAT` | `ecs` (default), `logstash` or `gelf` structured logs |

## Monitoring

Metrics are exposed at `/actuator/prometheus`, which requires the admin authority:

| Metric | Tags | Use |
|---|---|---|
| `integration_message_seconds` | `channel`, `route`, `outcome` (`completed`, `duplicate`, `failed`, `dead-lettered`), `error_category` | Volume, latency, error rate per integration |
| `integration_connector_calls_seconds` | `connector`, `type`, `outcome` | Downstream latency and failures |
| `integration_connector_retries_total` | `connector` | Retry pressure |
| `integration_messages_dead_lettered_total` | `route` | DLQ inflow |
| `integration_messages_duplicates_total` | `route` | Duplicate deliveries |
| `kafka_consumer_*` | | Consumer lag |

Logs carry `correlationId`, `messageId`, `channel` and `route` (MDC), plus trace and span ids. Replays and admin
actions are written to the `integration.audit` logger.

Suggested alerts:

* Dead-letter rate > 0 for 5 minutes on a route.
* `outcome="failed"` ratio > 5% for 10 minutes.
* A circuit breaker is not `CLOSED` (shown in `/actuator/health` details and `/api/v1/admin/integrations`).
* Consumer lag keeps growing.
* `AUTHENTICATION` errors on a connector, which usually means an expired or rotated credential.
* A channel status of `STOPPED`; health then reports DOWN.

## Admin API

All endpoints require `SCOPE_integration.admin`.

| Endpoint | Purpose |
|---|---|
| `GET /api/v1/admin/integrations` | Channels (with runtime status), routes, connectors (circuit state). Contains no secrets |
| `GET /api/v1/admin/executions?status=FAILED&route=case-create&correlationId=…&limit=50` | Search executions |
| `GET /api/v1/admin/executions/{messageId}` | One execution |
| `POST /api/v1/admin/executions/{messageId}/replay` | Re-process a retained payload. Bypasses idempotency and is audited |

## Failure handling procedures

**A message is in the route DLQ** (`<topic>.DLQ`). The headers `x-error-category`, `x-error-code` and
`x-error-message` explain the failure. The original headers are kept, including `kafka_replyTopic`,
`kafka_correlationId` and `x-correlation-id`.

1. Find the execution by its correlation id with the admin API.
2. Fix the cause: a contract problem at the requestor, a downstream outage, or a configuration error.
3. Replay. Either:
   * use the admin replay endpoint, if the route has `retain-payload: true`; or
   * re-publish the DLQ record to the request topic, using your Kafka tooling or a temporary configuration-only
     channel that consumes the DLQ topic with the same route.

**Records are in the container DLT** (`<topic>.DLT`). The pipeline could not handle these at all: for example the
dead-letter publish itself failed, or there was an unexpected internal error. Check the logs for the record's
topic, partition and offset, fix the cause, then re-publish the records.

**A circuit is open for a connector.** The dependency is failing. Messages for that route fail fast (`CIRCUIT_OPEN`)
and are dead-lettered or answered with an error reply. Other integrations are unaffected. The circuit closes on
its own after `wait-duration-in-open-state` once test calls succeed.

**Start-up fails with "Invalid integration configuration".** The message lists every problem. Fix the configuration
file and redeploy. Running replicas are not affected because the rolling update stops.

**Rotating the payload key.** Deploy a new `INTEGRATION_PAYLOAD_KEY` and `INTEGRATION_PAYLOAD_KEY_ID`. Payloads
retained under the old key cannot be decrypted after rotation, so either replay them before you rotate or let them
expire.

## Security checklist

* Use `integration.security.mode=oauth2` in every shared environment. `none` is for local use only, and the service
  logs a warning when it is set.
* All secrets (`*_TOKEN`, `*_SECRET`, API keys, `INTEGRATION_PAYLOAD_KEY`, `DB_PASSWORD`) come from the secret
  manager.
* `Authorization`, `Cookie` and `X-API-Key` headers are never stored, forwarded or dead-lettered.
* Keep `retain-payload` off unless replay from the database is required, and set `execution-retention` to match the
  data policy.
