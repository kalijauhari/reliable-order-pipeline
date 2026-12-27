package com.example.orderpipeline.events.outbox;

import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;

public class OutboxRepository {

    private final JdbcTemplate jdbc;

    public OutboxRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(UUID eventId, UUID aggregateId, String topic, String correlationId, String payload) {
        jdbc.update("""
                INSERT INTO outbox_events (event_id, aggregate_id, topic, correlation_id, payload)
                VALUES (?, ?, ?, ?, ?)
                """,
                eventId, aggregateId, topic, correlationId, payload);
    }

    /**
     * Locks up to {@code batchSize} unsent rows until the surrounding transaction ends.
     * SKIP LOCKED makes concurrent publisher instances take disjoint batches instead of blocking on, or
     * double-publishing, each other's rows. Must be called inside a transaction.
     */
    public List<OutboxEvent> claimUnsent(int batchSize) {
        return jdbc.query("""
                SELECT id, event_id, aggregate_id, topic, correlation_id, payload
                FROM outbox_events
                WHERE sent_at IS NULL
                ORDER BY id
                LIMIT ?
                FOR UPDATE SKIP LOCKED
                """,
                (rs, rowNum) -> new OutboxEvent(
                        rs.getLong("id"),
                        rs.getObject("event_id", UUID.class),
                        rs.getObject("aggregate_id", UUID.class),
                        rs.getString("topic"),
                        rs.getString("correlation_id"),
                        rs.getString("payload")),
                batchSize);
    }

    public void markSent(long id) {
        jdbc.update("UPDATE outbox_events SET sent_at = now() WHERE id = ?", id);
    }

    public long countUnsent() {
        return jdbc.queryForObject("SELECT count(*) FROM outbox_events WHERE sent_at IS NULL", Long.class);
    }

    /** Measured with the database clock, which also stamped created_at, so service clock skew cannot distort it. */
    public double oldestUnsentAgeSeconds() {
        return jdbc.queryForObject("""
                SELECT coalesce(extract(epoch FROM now() - min(created_at)), 0)
                FROM outbox_events
                WHERE sent_at IS NULL
                """, Double.class);
    }
}
