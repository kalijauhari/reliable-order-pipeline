package com.example.orderpipeline.events;

import java.math.BigDecimal;
import java.util.UUID;

public record OrderCreated(UUID orderId, String customerId, BigDecimal amount) {
}
