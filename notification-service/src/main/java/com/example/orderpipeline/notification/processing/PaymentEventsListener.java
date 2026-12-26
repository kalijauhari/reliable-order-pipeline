package com.example.orderpipeline.notification.processing;

import com.example.orderpipeline.events.EventCodec;
import com.example.orderpipeline.events.PaymentCompleted;
import com.example.orderpipeline.events.PaymentFailed;
import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.notification.domain.NotificationType;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

// Exceptions are deliberately not caught: the container's error handler retries with backoff and
// finally dead-letters the record (see ReliableMessagingAutoConfiguration).
@Component
public class PaymentEventsListener {

    private final EventCodec codec;
    private final NotificationService notifications;

    public PaymentEventsListener(EventCodec codec, NotificationService notifications) {
        this.codec = codec;
        this.notifications = notifications;
    }

    @KafkaListener(topics = Topics.PAYMENT_COMPLETED)
    public void onPaymentCompleted(String message) {
        var event = codec.deserialize(message, PaymentCompleted.class);
        var orderId = event.payload().orderId();
        notifications.notify(event, orderId, NotificationType.PAYMENT_COMPLETED,
                "Your payment for order " + orderId + " was successful.");
    }

    @KafkaListener(topics = Topics.PAYMENT_FAILED)
    public void onPaymentFailed(String message) {
        var event = codec.deserialize(message, PaymentFailed.class);
        var orderId = event.payload().orderId();
        notifications.notify(event, orderId, NotificationType.PAYMENT_FAILED,
                "Your payment for order " + orderId + " failed: " + event.payload().reason());
    }
}
