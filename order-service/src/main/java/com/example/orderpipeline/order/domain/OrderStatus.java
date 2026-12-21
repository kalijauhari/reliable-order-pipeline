package com.example.orderpipeline.order.domain;

public enum OrderStatus {
    CREATED,
    PAID,
    PAYMENT_FAILED;

    /** An order is decided exactly once: only CREATED orders can move, and only to a payment outcome. */
    public boolean canTransitionTo(OrderStatus target) {
        return this == CREATED && (target == PAID || target == PAYMENT_FAILED);
    }
}
