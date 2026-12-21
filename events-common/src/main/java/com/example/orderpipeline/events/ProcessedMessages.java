package com.example.orderpipeline.events;

import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Idempotent-consumer guard. Call {@link #markProcessed} as the first statement of the same database
 * transaction that applies the business change: if the change rolls back, the marker rolls back too,
 * so a redelivery is processed again; if it commits, the marker is committed with it, so a redelivery
 * is skipped. Marker and effect can never disagree.
 */
public class ProcessedMessages {

    private final JdbcTemplate jdbc;

    public ProcessedMessages(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * @return true if this is the first time the event is seen, false if it was already processed.
     *     Uses the affected row count rather than a caught unique violation, which would abort the
     *     surrounding PostgreSQL transaction.
     */
    public boolean markProcessed(UUID eventId) {
        int inserted = jdbc.update(
                "INSERT INTO processed_messages (event_id) VALUES (?) ON CONFLICT (event_id) DO NOTHING",
                eventId);
        return inserted == 1;
    }
}
