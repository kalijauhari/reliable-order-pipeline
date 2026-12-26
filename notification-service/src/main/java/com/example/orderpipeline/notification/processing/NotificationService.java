package com.example.orderpipeline.notification.processing;

import com.example.orderpipeline.events.EventEnvelope;
import com.example.orderpipeline.events.ProcessedMessages;
import com.example.orderpipeline.notification.domain.Notification;
import com.example.orderpipeline.notification.domain.NotificationRepository;
import com.example.orderpipeline.notification.domain.NotificationType;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Idempotent consumer, in one DB transaction:
 * <ol>
 *   <li>processed_messages marker: guards against the same <em>event</em> being delivered twice;</li>
 *   <li>notifications row, UNIQUE(order_id, notification_type): guards against the same <em>order</em>
 *       being notified twice even when it arrives in a different event.</li>
 * </ol>
 * Any exception rolls back both, so a redelivered record starts from a clean slate.
 *
 * <p>There is deliberately no outbox here. The outbox pattern exists to publish an event atomically with a
 * database write; this service is a terminal consumer and emits no further events, so there is nothing to
 * publish and the database transaction alone gives it exactly-once effects.
 */
@Service
public class NotificationService {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    private final ProcessedMessages processedMessages;
    private final NotificationRepository notifications;
    private final NotificationSender sender;
    private final Counter duplicateEvents;
    private final Counter duplicateNotifications;

    public NotificationService(ProcessedMessages processedMessages, NotificationRepository notifications,
                               NotificationSender sender, MeterRegistry meters) {
        this.processedMessages = processedMessages;
        this.notifications = notifications;
        this.sender = sender;
        this.duplicateEvents = Counter.builder("notifications.events.duplicate").register(meters);
        this.duplicateNotifications = Counter.builder("notifications.orders.duplicate").register(meters);
    }

    @Transactional
    public void notify(EventEnvelope<?> event, UUID orderId, NotificationType type, String message) {
        if (!processedMessages.markProcessed(event.eventId())) {
            duplicateEvents.increment();
            log.info("Skipping already processed event {}", event.eventId());
            return;
        }

        var notification = new Notification(UUID.randomUUID(), orderId, type, event.correlationId(), message);
        if (!notifications.insertIfAbsent(notification)) {
            // Skipped, not thrown: retrying would hit the same row, and the marker stays so this
            // event is not looked at again.
            duplicateNotifications.increment();
            log.warn("Order {} already has a {} notification; skipping event {}", orderId, type, event.eventId());
            return;
        }

        // Sent only after the row is stored, and a send failure rolls the row back, so a retry sends again.
        sender.send(notification);
    }
}
