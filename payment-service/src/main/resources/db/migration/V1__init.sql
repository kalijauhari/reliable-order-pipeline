CREATE TABLE payments (
    id             UUID PRIMARY KEY,
    -- Business-level idempotency key: one payment per order, whatever eventId the request arrived with.
    order_id       UUID           NOT NULL UNIQUE,
    customer_id    VARCHAR(100)   NOT NULL,
    amount         NUMERIC(12, 2) NOT NULL CHECK (amount > 0),
    status         VARCHAR(20)    NOT NULL CHECK (status IN ('COMPLETED', 'FAILED')),
    failure_reason VARCHAR(255),
    created_at     TIMESTAMPTZ    NOT NULL DEFAULT now()
);

-- Events waiting to be published. Written in the same transaction as the payment they describe.
CREATE TABLE outbox_events (
    id             BIGSERIAL PRIMARY KEY,
    event_id       UUID         NOT NULL UNIQUE,
    aggregate_id   UUID         NOT NULL,
    topic          VARCHAR(100) NOT NULL,
    correlation_id VARCHAR(100) NOT NULL,
    payload        TEXT         NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    sent_at        TIMESTAMPTZ
);

-- The poller only ever scans unsent rows, so index just those.
CREATE INDEX outbox_events_unsent_idx ON outbox_events (id) WHERE sent_at IS NULL;

CREATE TABLE processed_messages (
    event_id     UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
