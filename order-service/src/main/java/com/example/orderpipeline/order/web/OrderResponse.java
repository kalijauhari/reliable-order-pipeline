package com.example.orderpipeline.order.web;

import com.example.orderpipeline.order.domain.Order;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record OrderResponse(UUID id, String customerId, BigDecimal amount, String status, Instant createdAt) {

    static OrderResponse from(Order order) {
        return new OrderResponse(order.id(), order.customerId(), order.amount(), order.status().name(),
                order.createdAt());
    }
}
