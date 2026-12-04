CREATE TABLE outbox_events (
    event_id       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    exchange_name  VARCHAR(128) NOT NULL,
    routing_key    VARCHAR(128) NOT NULL,
    event_type     VARCHAR(128) NOT NULL,
    schema_version INT NOT NULL DEFAULT 1,
    aggregate_id   UUID NOT NULL,
    correlation_id VARCHAR(128) NOT NULL,
    payload        JSONB NOT NULL,
    status         VARCHAR(16) NOT NULL DEFAULT 'PENDING'
                       CHECK (status IN ('PENDING', 'PUBLISHED', 'DEAD')),
    attempts       INT NOT NULL DEFAULT 0,
    last_error     TEXT,
    next_retry_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at   TIMESTAMPTZ
);

CREATE INDEX idx_outbox_due
    ON outbox_events (next_retry_at, created_at)
    WHERE status = 'PENDING';

CREATE TABLE processed_events (
    event_id     UUID PRIMARY KEY,
    event_type   VARCHAR(128) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
