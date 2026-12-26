-- No outbox_events table: this service publishes no events (see NotificationService).
CREATE TABLE notifications (
    id                UUID PRIMARY KEY,
    order_id          UUID         NOT NULL,
    notification_type VARCHAR(30)  NOT NULL CHECK (notification_type IN ('PAYMENT_COMPLETED', 'PAYMENT_FAILED')),
    correlation_id    VARCHAR(100) NOT NULL,
    message           TEXT         NOT NULL,
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    -- Business-level idempotency key: one notification of each type per order, whatever eventId asked for it.
    CONSTRAINT notifications_order_type_unique UNIQUE (order_id, notification_type)
);

CREATE TABLE processed_messages (
    event_id     UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
