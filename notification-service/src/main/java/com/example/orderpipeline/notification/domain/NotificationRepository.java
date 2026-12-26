package com.example.orderpipeline.notification.domain;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class NotificationRepository {

    private final JdbcTemplate jdbc;

    public NotificationRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Business-level idempotency: UNIQUE(order_id, notification_type) allows one notification of each
     * type per order no matter which event asked for it. ON CONFLICT DO NOTHING plus the row count reports
     * "already notified" as a normal result; a caught unique-violation exception would instead abort the
     * surrounding PostgreSQL transaction.
     *
     * @return true if the notification was inserted, false if it already existed
     */
    public boolean insertIfAbsent(Notification notification) {
        int inserted = jdbc.update("""
                INSERT INTO notifications (id, order_id, notification_type, correlation_id, message)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (order_id, notification_type) DO NOTHING
                """,
                notification.id(), notification.orderId(), notification.type().name(),
                notification.correlationId(), notification.message());
        return inserted == 1;
    }
}
