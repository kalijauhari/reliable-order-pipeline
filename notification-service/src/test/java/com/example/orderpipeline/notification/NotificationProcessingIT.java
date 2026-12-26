package com.example.orderpipeline.notification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.example.orderpipeline.events.Correlation;
import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.testing.Timeouts;
import com.example.orderpipeline.notification.domain.Notification;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class NotificationProcessingIT extends NotificationTestSupport {

    @Test
    void paymentCompletedIsStoredAndSentWithTheEventsCorrelationIdInLoggingContext() {
        var seenCorrelationId = new AtomicReference<String>();
        doAnswer(invocation -> {
            seenCorrelationId.set(Correlation.current());
            return invocation.callRealMethod();
        }).when(sender).send(any(Notification.class));
        var orderId = UUID.randomUUID();
        var event = paymentCompleted(orderId);

        send(Topics.PAYMENT_COMPLETED, orderId, event);

        awaitNotificationFor(orderId);
        var row = jdbc.queryForMap("SELECT * FROM notifications WHERE order_id = ?", orderId);
        assertThat(row.get("notification_type")).isEqualTo("PAYMENT_COMPLETED");
        assertThat(row.get("correlation_id")).isEqualTo(event.correlationId());
        assertThat((String) row.get("message")).contains(orderId.toString());
        await().atMost(Timeouts.EVENTUALLY).until(() -> seenCorrelationId.get() != null);
        assertThat(seenCorrelationId.get()).isEqualTo(event.correlationId());
    }

    @Test
    void paymentFailedIsStoredWithTheFailureReason() {
        var orderId = UUID.randomUUID();

        send(Topics.PAYMENT_FAILED, orderId, paymentFailed(orderId));

        awaitNotificationFor(orderId);
        var row = jdbc.queryForMap("SELECT * FROM notifications WHERE order_id = ?", orderId);
        assertThat(row.get("notification_type")).isEqualTo("PAYMENT_FAILED");
        assertThat((String) row.get("message")).contains("card declined");
    }

    /**
     * Guard 1 (processed_messages): the same event delivered twice produces one notification.
     *
     * <p>Written to fail if that guard is removed. UNIQUE(order_id, notification_type) alone would still
     * leave one row and one send, so the assertions look at what only the event-level guard changes: the
     * second delivery must be counted as a duplicate <em>event</em>, not as a duplicate notification.
     */
    @Test
    void sameEventDeliveredTwiceProducesOneNotification() {
        double duplicateEventsBefore = counter("notifications.events.duplicate");
        double duplicateNotificationsBefore = counter("notifications.orders.duplicate");
        var orderId = UUID.randomUUID();
        var event = paymentCompleted(orderId);

        send(Topics.PAYMENT_COMPLETED, orderId, event);
        send(Topics.PAYMENT_COMPLETED, orderId, event);

        awaitCounterAtLeast("notifications.events.duplicate", duplicateEventsBefore + 1);
        assertThat(counter("notifications.events.duplicate")).isEqualTo(duplicateEventsBefore + 1);
        assertThat(counter("notifications.orders.duplicate")).isEqualTo(duplicateNotificationsBefore);
        assertThat(notificationCount(orderId)).isEqualTo(1);
        assertThat(processedCount(event.eventId())).isEqualTo(1);
        verify(sender, times(1)).send(any(Notification.class));
    }

    /**
     * Guard 2 (UNIQUE(order_id, notification_type) with ON CONFLICT DO NOTHING): a different event for the
     * same order produces no second notification, and is skipped rather than thrown.
     *
     * <p>Written to fail if that guard is removed: a plain INSERT would throw, the record would be retried
     * and dead-lettered, and the duplicate-notification counter would never move.
     */
    @Test
    void sameOrderWithADifferentEventIdProducesOneNotification() {
        double duplicateEventsBefore = counter("notifications.events.duplicate");
        double duplicateNotificationsBefore = counter("notifications.orders.duplicate");
        var orderId = UUID.randomUUID();
        var first = paymentCompleted(orderId);
        var second = paymentCompleted(orderId);

        send(Topics.PAYMENT_COMPLETED, orderId, first);
        send(Topics.PAYMENT_COMPLETED, orderId, second);

        awaitCounterAtLeast("notifications.orders.duplicate", duplicateNotificationsBefore + 1);
        assertThat(counter("notifications.orders.duplicate")).isEqualTo(duplicateNotificationsBefore + 1);
        assertThat(counter("notifications.events.duplicate")).isEqualTo(duplicateEventsBefore);
        assertThat(notificationCount(orderId)).isEqualTo(1);
        // A thrown exception would have rolled the marker back; a skip commits it so the event is final.
        assertThat(processedCount(second.eventId())).isEqualTo(1);
        verify(sender, times(1)).send(any(Notification.class));
    }
}
