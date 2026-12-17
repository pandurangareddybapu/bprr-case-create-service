-- Operational metadata only. This database is NOT a system of record for any business data.

CREATE TABLE integration_execution (
    message_id      VARCHAR(64)              NOT NULL PRIMARY KEY,
    correlation_id  VARCHAR(128)             NOT NULL,
    causation_id    VARCHAR(128),
    channel_id      VARCHAR(100)             NOT NULL,
    route_id        VARCHAR(100),
    message_type    VARCHAR(200),
    client_id       VARCHAR(200),
    transport       VARCHAR(300),
    idempotency_key VARCHAR(256),
    status          VARCHAR(20)              NOT NULL,
    error_category  VARCHAR(30),
    error_code      VARCHAR(100),
    error_message   VARCHAR(1000),
    dead_lettered   BOOLEAN                  NOT NULL DEFAULT FALSE,
    received_at     TIMESTAMP WITH TIME ZONE NOT NULL,
    completed_at    TIMESTAMP WITH TIME ZONE
);

CREATE INDEX ix_integration_execution_received ON integration_execution (received_at);
CREATE INDEX ix_integration_execution_status ON integration_execution (status, received_at);
CREATE INDEX ix_integration_execution_route ON integration_execution (route_id, received_at);
CREATE INDEX ix_integration_execution_correlation ON integration_execution (correlation_id);

-- Retained inbound payloads for controlled replay (opt-in per route, encrypted at rest).
CREATE TABLE integration_payload (
    message_id VARCHAR(64)              NOT NULL PRIMARY KEY
        REFERENCES integration_execution (message_id) ON DELETE CASCADE,
    key_id     VARCHAR(50)              NOT NULL,
    content    TEXT                     NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE integration_idempotency (
    scope      VARCHAR(100)             NOT NULL,
    idem_key   VARCHAR(256)             NOT NULL,
    message_id VARCHAR(64)              NOT NULL,
    status     VARCHAR(20)              NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
    PRIMARY KEY (scope, idem_key)
);

CREATE INDEX ix_integration_idempotency_expires ON integration_idempotency (expires_at);
