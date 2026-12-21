package com.example.orderpipeline.events;

import java.time.Instant;
import java.util.UUID;

/**
 * Wire format of every event on every topic.
 *
 * <ul>
 *   <li>{@code eventId} is the idempotency key consumers deduplicate on.</li>
 *   <li>{@code correlationId} ties together all log lines and events caused by one original request.</li>
 *   <li>{@code schemaVersion} lets consumers detect and handle future payload changes.</li>
 * </ul>
 */
public record EventEnvelope<T>(
        UUID eventId,
        String correlationId,
        int schemaVersion,
        Instant occurredAt,
        T payload) {

    public static final int CURRENT_SCHEMA_VERSION = 1;

    public static <T> EventEnvelope<T> create(String correlationId, T payload) {
        return new EventEnvelope<>(UUID.randomUUID(), correlationId, CURRENT_SCHEMA_VERSION, Instant.now(), payload);
    }
}
