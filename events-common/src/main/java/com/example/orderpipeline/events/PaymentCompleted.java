package com.example.orderpipeline.events;

import java.util.UUID;

public record PaymentCompleted(UUID orderId) {
}
