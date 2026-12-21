package com.example.orderpipeline.payment.domain;

import java.math.BigDecimal;
import java.util.UUID;

public record Payment(
        UUID id,
        UUID orderId,
        String customerId,
        BigDecimal amount,
        PaymentStatus status,
        String failureReason) {
}
