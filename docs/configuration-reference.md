# Configuration reference

All integration behaviour lives under `integration.*`. Configuration is loaded from:

1. `integration-application/src/main/resources/application.yml`: runtime defaults (Kafka, DB, security, actuator).
2. `classpath:integrations/case-integrations.yml`: the integrations shipped with the image.
3. `${INTEGRATION_CONFIG_FILE:./config/integrations.yml}`: an optional external file (ConfigMap). It is merged with
   the files above and overrides them.

Durations use Spring syntax (`500ms`, `10s`, `7d`) and sizes use `512KB` or `1MB`. Secrets are always `${ENV_VAR}`
references. Never put a secret value in a file.

## Channels: `integration.channels.<id>`

| Key | Default | Description |
|---|---|---|
| `type` | — | `rest`, `webhook` or `kafka` |
| `enabled` | `true` | Disabled channels refuse traffic (Kafka containers are not started) |
| `route` | — | Default route |
| `routes[]` | — | Content-based routing: `{ when: <expression>, route: <id> }`, evaluated in order |
| `allowed-clients` | any | Authenticated client ids allowed to use the channel |
| `max-payload-size` | `1MB` | Larger payloads are rejected (`PAYLOAD_TOO_LARGE`) |

**rest**: `POST /api/v1/inbound/{id}` for authenticated callers.

**webhook**: `POST /api/v1/webhooks/{id}`, authenticated by an HMAC signature:

| Key | Default | Description |
|---|---|---|
| `webhook.signature-header` | — | e.g. `X-Hub-Signature-256` |
| `webhook.secret` | — | `${SECRET}` |
| `webhook.algorithm` | `HmacSHA256` | JCA MAC algorithm |
| `webhook.prefix` | `""` | e.g. `sha256=` |
| `webhook.encoding` | `hex` | `hex` or `base64` |

**kafka**:

| Key | Default | Description |
|---|---|---|
| `kafka.topics` | — | Topics to consume |
| `kafka.group-id` | `spring.kafka.consumer.group-id` | Consumer group |
| `kafka.concurrency` | `1` | Consumer threads per replica |
| `kafka.dead-letter-topic` | `<topic>.DLT` | Container-level DLT for failures the route did not handle |
| `kafka.max-attempts` | `3` | Container-level attempts before the DLT |
| `kafka.backoff` | `1s` | Initial container back-off |
| `kafka.consumer-properties` | — | Native consumer overrides |

## Routes: `integration.routes.<id>`

| Key | Default | Description |
|---|---|---|
| `message-type` | — | Default `x-message-type` when the caller sends none |
| `validation.schema` | — | JSON Schema location (`classpath:` / `file:`) |
| `validation.required-headers` | — | Header names that must be present |
| `validation.schema-versions` | any | Accepted `x-schema-version` values |
| `idempotency.enabled` | `false` | Duplicate detection |
| `idempotency.key-expression` | `headers['idempotency-key'] ?: headers['x-message-id']` | Key expression |
| `idempotency.ttl` | `1d` | How long keys are remembered |
| `transform.base` | empty object | Starting document, e.g. `payload` |
| `transform.fields.<path>` | — | Ordered `target.path: expression` pairs. Fields that evaluate to null are omitted |
| `transform.remove` | — | Paths removed after mapping |
| `targets[]` | — | See below |
| `reply.*` | disabled | See below |
| `dead-letter.connector` / `.destination` | — | Where failed messages go (original bytes, with `x-error-*` headers) |
| `retain-payload` | `false` | Keep the encrypted payload for admin replay (needs `integration.persistence.payload-encryption-key`) |

`targets[]`:

| Key | Default | Description |
|---|---|---|
| `connector` | — | Connector id |
| `name` | connector id | Name used in delivery metadata |
| `when` | always | Condition; the target is skipped when false. If no target matches, the result is `NO_TARGET_MATCHED` |
| `destination` / `destination-expression` | connector default | Path (http) or topic (kafka). The expression takes precedence when it yields a value |
| `transform` | route body | Target-specific mapping |
| `headers.<Name>` | — | Expression per outbound header (case preserved) |
| `capture-response` | `true` | The response becomes `response` for the reply |

`reply`. Setting any key enables it; set `enabled: false` to disable:

| Key | Default | Description |
|---|---|---|
| `connector` | — | Where to publish the reply. Optional for REST, where the reply is the HTTP body |
| `destination` / `destination-expression` | — | e.g. `headers['kafka_replytopic'] ?: headers['x-reply-to']` |
| `message-type` | request type | `x-message-type` of the reply |
| `success` | captured response, else body | Transform for success |
| `error` | standard error document | Transform for failures (`error.category`, `.code`, `.message`, `.details`) |
| `on-error` | `true` | Send error replies |
| `headers.<Name>` | — | Extra reply headers, e.g. `kafka_correlationId: "headers['kafka_correlationid']"` |

## Connectors: `integration.connectors.<id>`

Common keys:

| Key | Default | Description |
|---|---|---|
| `type` | — | `http` or `kafka` |
| `enabled` | `true` | |
| `retry.max-attempts` | `3` | Total attempts (`1` disables retry). Only TRANSIENT and THROTTLING failures are retried |
| `retry.initial-delay` / `multiplier` / `max-delay` / `jitter` | `200ms` / `2` / `5s` / `50ms` | Exponential back-off |
| `circuit-breaker.enabled` | `true` | |
| `circuit-breaker.failure-rate-threshold` | `50` | % of retryable failures that opens the circuit |
| `circuit-breaker.sliding-window-size` / `minimum-number-of-calls` | `20` / `10` | |
| `circuit-breaker.wait-duration-in-open-state` | `30s` | |
| `bulkhead.max-concurrent-calls` | `0` (unlimited) | Concurrency limit per connector |
| `bulkhead.max-wait` | `1s` | Wait for a slot before failing with THROTTLING |

**http**:

| Key | Default | Description |
|---|---|---|
| `http.base-url` | — (required) | |
| `http.path` | `""` | Default path; a target destination overrides it |
| `http.method` | `POST` | |
| `http.connect-timeout` / `http.read-timeout` | `5s` / `30s` | |
| `http.headers.<Name>` | — | Static headers |
| `http.auth.type` | `none` | `none`, `bearer`, `api-key`, `basic` or `oauth2` |
| `http.auth.token` | — | Bearer token or API key (`${SECRET}`) |
| `http.auth.header-name` | `X-API-Key` | Header used for `api-key` |
| `http.auth.username` / `password` | — | For `basic` |
| `http.auth.registration-id` | — | For `oauth2`: `spring.security.oauth2.client.registration.<id>` with `authorization-grant-type: client_credentials` |

**kafka**:

| Key | Default | Description |
|---|---|---|
| `kafka.default-topic` | — | Used when no destination is resolved |
| `kafka.key-expression` | `message.correlationId` | Record key |
| `kafka.send-timeout` | `10s` | Maximum wait for the broker acknowledgement, and maximum time blocked on metadata |
| `kafka.producer-properties` | — | Native overrides, e.g. another cluster's `bootstrap.servers` |

## Expressions (SpEL)

| Variable | Content |
|---|---|
| `payload` | Original inbound JSON (maps and lists) |
| `body` | Route body after `transform` |
| `response` | Captured response of the last target |
| `headers['name']` | Inbound headers, **lower-case** names |
| `message.*` | `messageId`, `correlationId`, `causationId`, `messageType`, `schemaVersion`, `source`, `channel`, `clientId`, `receivedAt`, `route` |
| `error.*` | `category`, `code`, `message`, `details` (error replies only) |
| `route`, `channel` | Ids |

Functions: `#uuid()`, `#now()`, `#today()`, `#epochMillis()`, `#base64(s)`, `#sha256(s)`, `#mask(s, visible)`.

Tips:

* String constants need inner quotes: `status: "'CREATED'"`.
* Missing map keys are `null`. Use `?.` when the object itself may be absent (`response?.id`, `payload?.x`).
* Defaults use the Elvis operator: `payload.priority ?: 'NORMAL'`.

## Security: `integration.security`

| Key | Default | Description |
|---|---|---|
| `mode` | `oauth2` | `oauth2` (set `spring.security.oauth2.resourceserver.jwt.issuer-uri`), `api-key`, or `none` (local only) |
| `admin-authority` | `SCOPE_integration.admin` | Required for `/api/v1/admin/**` and non-public actuator endpoints |
| `client-id-claims` | `azp, client_id, sub` | JWT claims used as the client id |
| `api-keys.<clientId>.key` | — | `${SECRET}` |
| `api-keys.<clientId>.authorities` | — | e.g. `[SCOPE_integration.admin]` |

## Persistence: `integration.persistence`

| Key | Default | Description |
|---|---|---|
| `type` | `jdbc` | `jdbc` (PostgreSQL; required for more than one replica) or `memory` (local) |
| `execution-retention` | `30d` | Retention of execution records and payloads |
| `payload-encryption-key` | — | Base64 AES-256 key (`${INTEGRATION_PAYLOAD_KEY}`); required when a route retains payloads |
| `payload-key-id` | `k1` | Stored with each payload (rotation) |
| `housekeeping-cron` | `0 17 * * * *` | Purge schedule |

## Example: a new Kafka → HTTP integration

```yaml
integration:
  channels:
    address-change:
      type: kafka
      route: address-change
      kafka:
        topics: [ crm.address.changed.v2 ]
        concurrency: 2
  routes:
    address-change:
      message-type: AddressChanged
      validation:
        schema: file:/app/config/schemas/address-changed.v2.json
        schema-versions: [ "2" ]
      idempotency: { enabled: true, key-expression: "payload.eventId", ttl: 3d }
      transform:
        fields:
          customerRef: payload.customerId
          address: payload.newAddress
          effectiveFrom: "payload.effectiveDate ?: #today()"
      targets:
        - connector: billing-api
          destination-expression: "'/customers/' + payload.customerId + '/address'"
      dead-letter: { connector: case-reply-kafka, destination: crm.address.changed.v2.DLQ }
  connectors:
    billing-api:
      type: http
      http:
        base-url: ${BILLING_API_URL}
        method: PUT
        auth: { type: oauth2, registration-id: billing }
      bulkhead: { max-concurrent-calls: 20 }
```
