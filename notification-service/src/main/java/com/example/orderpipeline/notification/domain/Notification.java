package com.example.orderpipeline.notification.domain;

import java.util.UUID;

public record Notification(
        UUID id,
        UUID orderId,
        NotificationType type,
        String correlationId,
        String message) {
}
