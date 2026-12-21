package com.example.orderpipeline.order.outbox;

import java.util.UUID;

public record OutboxEvent(
        long id,
        UUID eventId,
        UUID aggregateId,
        String topic,
        String correlationId,
        String payload) {
}
