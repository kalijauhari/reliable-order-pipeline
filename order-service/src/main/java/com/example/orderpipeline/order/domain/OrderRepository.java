package com.example.orderpipeline.order.domain;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

@Repository
public class OrderRepository {

    private static final RowMapper<Order> ROW_MAPPER = OrderRepository::mapRow;

    private final JdbcTemplate jdbc;

    public OrderRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(Order order) {
        jdbc.update("""
                INSERT INTO orders (id, customer_id, amount, status, created_at, updated_at)
                VALUES (?, ?, ?, ?, now(), now())
                """,
                order.id(), order.customerId(), order.amount(), order.status().name());
    }

    public Optional<Order> findById(UUID id) {
        return jdbc.query("SELECT * FROM orders WHERE id = ?", ROW_MAPPER, id).stream().findFirst();
    }

    /** Locks the row so two concurrent payment events for one order cannot both pass the transition check. */
    public Optional<Order> findByIdForUpdate(UUID id) {
        return jdbc.query("SELECT * FROM orders WHERE id = ? FOR UPDATE", ROW_MAPPER, id).stream().findFirst();
    }

    public void updateStatus(UUID id, OrderStatus status) {
        jdbc.update("UPDATE orders SET status = ?, updated_at = now() WHERE id = ?", status.name(), id);
    }

    private static Order mapRow(ResultSet rs, int rowNum) throws SQLException {
        return new Order(
                rs.getObject("id", UUID.class),
                rs.getString("customer_id"),
                rs.getBigDecimal("amount"),
                OrderStatus.valueOf(rs.getString("status")),
                rs.getObject("created_at", OffsetDateTime.class).toInstant(),
                rs.getObject("updated_at", OffsetDateTime.class).toInstant());
    }
}
