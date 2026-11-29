CREATE TABLE webhook_endpoints (
    id                         uuid        PRIMARY KEY,
    url                        text        NOT NULL,
    description                text        NULL,
    event_types                text[]      NOT NULL,
    filter                     text        NULL,
    enabled                    boolean     NOT NULL,
    disabled_reason            text        NULL,
    disabled_at                timestamptz NULL,
    failing_since              timestamptz NULL,
    secret_rotated_at          timestamptz NULL,
    previous_secret_expires_at timestamptz NULL,
    revision                   integer     NOT NULL,
    created_at                 timestamptz NOT NULL,
    created_by                 text        NOT NULL,
    updated_at                 timestamptz NOT NULL
);

CREATE INDEX webhook_endpoints_event_types_idx ON webhook_endpoints USING gin (event_types);
CREATE INDEX webhook_endpoints_created_idx ON webhook_endpoints (created_at DESC, id DESC);
