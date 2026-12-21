package com.example.orderpipeline.payment.domain;

import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class PaymentRepository {

    private final JdbcTemplate jdbc;

    public PaymentRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Business-level idempotency: UNIQUE(order_id) allows one payment per order no matter which event
     * asked for it. ON CONFLICT DO NOTHING plus the row count reports "already paid" as a normal result.
     * A caught unique-violation exception would instead abort the surrounding PostgreSQL transaction.
     *
     * @return true if the payment was inserted, false if the order already had one
     */
    public boolean insertIfAbsent(Payment payment) {
        int inserted = jdbc.update("""
                INSERT INTO payments (id, order_id, customer_id, amount, status, failure_reason)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (order_id) DO NOTHING
                """,
                payment.id(), payment.orderId(), payment.customerId(), payment.amount(),
                payment.status().name(), payment.failureReason());
        return inserted == 1;
    }

    public Optional<PaymentStatus> findStatusByOrderId(UUID orderId) {
        return jdbc.query("SELECT status FROM payments WHERE order_id = ?",
                (rs, rowNum) -> PaymentStatus.valueOf(rs.getString("status")), orderId).stream().findFirst();
    }
}
