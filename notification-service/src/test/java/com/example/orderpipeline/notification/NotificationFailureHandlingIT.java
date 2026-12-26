package com.example.orderpipeline.notification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.testing.Timeouts;
import com.example.orderpipeline.events.testing.TopicReader;
import com.example.orderpipeline.notification.domain.Notification;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class NotificationFailureHandlingIT extends NotificationTestSupport {

    @Test
    void persistentFailureIsRetriedThenDeadLetteredAndLeavesNoPartialState() {
        // The send runs after the notification row is inserted, so this proves the marker and the row are
        // one transaction: both must be gone after the failed attempts.
        doThrow(new IllegalStateException("provider down")).when(sender).send(any(Notification.class));
        var orderId = UUID.randomUUID();
        var event = paymentCompleted(orderId);

        send(Topics.PAYMENT_COMPLETED, orderId, event);

        var deadLettered = TopicReader.read(Topics.deadLetterOf(Topics.PAYMENT_COMPLETED),
                r -> r.value().contains(event.eventId().toString()), 1, Timeouts.EVENTUALLY);
        assertThat(deadLettered).hasSize(1);
        // Original bytes are preserved, so the record can be replayed unchanged.
        assertThat(deadLettered.get(0).value()).isEqualTo(codec.serialize(event));
        // One initial attempt plus the two configured retries.
        verify(sender, times(3)).send(any(Notification.class));
        assertThat(notificationCount(orderId)).isZero();
        assertThat(processedCount(event.eventId())).isZero();
    }

    @Test
    void poisonMessageGoesStraightToTheDeadLetterTopicWithoutRetries() {
        var key = UUID.randomUUID().toString();

        kafka.send(Topics.PAYMENT_FAILED, key, "this is {not valid json");

        var deadLettered = TopicReader.read(Topics.deadLetterOf(Topics.PAYMENT_FAILED),
                r -> key.equals(r.key()), 1, Timeouts.EVENTUALLY);
        assertThat(deadLettered).hasSize(1);
        assertThat(deadLettered.get(0).value()).isEqualTo("this is {not valid json");
        verify(sender, never()).send(any(Notification.class));
    }
}
