package com.example.orderpipeline.events;

import java.util.UUID;

public record PaymentFailed(UUID orderId, String reason) {
}
