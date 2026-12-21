package com.example.orderpipeline.order.domain;

import com.example.orderpipeline.events.OrderCreated;
import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.outbox.OutboxService;
import java.math.BigDecimal;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderService {

    private final OrderRepository orders;
    private final OutboxService outbox;

    public OrderService(OrderRepository orders, OutboxService outbox) {
        this.orders = orders;
        this.outbox = outbox;
    }

    /** The order row and its outbox event are written in one transaction: both exist or neither does. */
    @Transactional
    public Order create(String customerId, BigDecimal amount, String correlationId) {
        var orderId = UUID.randomUUID();
        orders.insert(new Order(orderId, customerId, amount, OrderStatus.CREATED, null, null));
        outbox.append(Topics.ORDER_CREATED, orderId, correlationId, new OrderCreated(orderId, customerId, amount));
        return orders.findById(orderId).orElseThrow();
    }

    @Transactional(readOnly = true)
    public Order get(UUID orderId) {
        return orders.findById(orderId).orElseThrow(() -> new OrderNotFoundException(orderId));
    }
}
