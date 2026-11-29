CREATE TABLE webhook_messages (
    id           uuid        PRIMARY KEY,
    event_source text        NOT NULL,
    event_id     text        NOT NULL,
    event_type   text        NOT NULL,
    event_time   timestamptz NOT NULL,
    payload      jsonb       NOT NULL,
    received_at  timestamptz NOT NULL,
    UNIQUE (event_source, event_id)
);

CREATE INDEX webhook_messages_received_idx ON webhook_messages (received_at);

CREATE TABLE webhook_deliveries (
    id                uuid        PRIMARY KEY,
    endpoint_id       uuid        NOT NULL REFERENCES webhook_endpoints (id) ON DELETE CASCADE,
    message_id        uuid        NOT NULL REFERENCES webhook_messages (id) ON DELETE CASCADE,
    status            text        NOT NULL CHECK (status IN ('pending', 'sending', 'succeeded', 'dead')),
    attempt_count     integer     NOT NULL DEFAULT 0,
    window_attempts   integer     NOT NULL DEFAULT 0,
    replay_pending    boolean     NOT NULL DEFAULT false,
    window_started_at timestamptz NOT NULL,
    next_attempt_at   timestamptz NULL,
    lease_until       timestamptz NULL,
    last_status_code  integer     NULL,
    last_error_kind   text        NULL,
    created_at        timestamptz NOT NULL,
    updated_at        timestamptz NOT NULL,
    completed_at      timestamptz NULL,
    UNIQUE (endpoint_id, message_id)
);

CREATE INDEX webhook_deliveries_due_idx ON webhook_deliveries (status, next_attempt_at);
CREATE INDEX webhook_deliveries_endpoint_idx ON webhook_deliveries (endpoint_id, created_at DESC, id DESC);
CREATE INDEX webhook_deliveries_message_idx ON webhook_deliveries (message_id);

CREATE TABLE webhook_attempts (
    delivery_id uuid        NOT NULL REFERENCES webhook_deliveries (id) ON DELETE CASCADE,
    number      integer     NOT NULL,
    started_at  timestamptz NOT NULL,
    duration_ms integer     NOT NULL,
    status_code integer     NULL,
    error_kind  text        NULL,
    trigger     text        NOT NULL CHECK (trigger IN ('auto', 'replay')),
    PRIMARY KEY (delivery_id, number)
);
