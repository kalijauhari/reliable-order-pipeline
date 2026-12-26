package com.example.orderpipeline.notification.processing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.example.orderpipeline.events.EventEnvelope;
import com.example.orderpipeline.events.PaymentCompleted;
import com.example.orderpipeline.events.ProcessedMessages;
import com.example.orderpipeline.notification.domain.Notification;
import com.example.orderpipeline.notification.domain.NotificationRepository;
import com.example.orderpipeline.notification.domain.NotificationType;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class NotificationServiceTest {

    private final ProcessedMessages processedMessages = mock(ProcessedMessages.class);
    private final NotificationRepository notifications = mock(NotificationRepository.class);
    private final NotificationSender sender = mock(NotificationSender.class);
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final NotificationService service =
            new NotificationService(processedMessages, notifications, sender, meters);

    private final UUID orderId = UUID.randomUUID();
    private final EventEnvelope<PaymentCompleted> event =
            EventEnvelope.create("corr-1", new PaymentCompleted(orderId));

    @BeforeEach
    void firstDeliveryAndFreshNotificationByDefault() {
        when(processedMessages.markProcessed(event.eventId())).thenReturn(true);
        when(notifications.insertIfAbsent(any())).thenReturn(true);
    }

    @Test
    void firstDeliveryStoresTheNotificationWithTheEventsCorrelationIdAndSendsIt() {
        service.notify(event, orderId, NotificationType.PAYMENT_COMPLETED, "paid");

        var stored = ArgumentCaptor.forClass(Notification.class);
        verify(notifications).insertIfAbsent(stored.capture());
        assertThat(stored.getValue().orderId()).isEqualTo(orderId);
        assertThat(stored.getValue().type()).isEqualTo(NotificationType.PAYMENT_COMPLETED);
        assertThat(stored.getValue().correlationId()).isEqualTo("corr-1");
        verify(sender).send(stored.getValue());
    }

    @Test
    void alreadyProcessedEventDoesNothingElse() {
        when(processedMessages.markProcessed(event.eventId())).thenReturn(false);

        service.notify(event, orderId, NotificationType.PAYMENT_COMPLETED, "paid");

        verifyNoInteractions(notifications, sender);
        assertThat(meters.counter("notifications.events.duplicate").count()).isEqualTo(1);
    }

    @Test
    void secondEventForTheSameOrderAndTypeIsSkippedWithoutThrowingAndSendsNothing() {
        when(notifications.insertIfAbsent(any())).thenReturn(false);

        service.notify(event, orderId, NotificationType.PAYMENT_COMPLETED, "paid");

        verify(sender, never()).send(any());
        assertThat(meters.counter("notifications.orders.duplicate").count()).isEqualTo(1);
    }

    @Test
    void sendFailurePropagatesSoTheTransactionRollsBack() {
        doThrow(new IllegalStateException("provider down")).when(sender).send(any());

        assertThatThrownBy(() -> service.notify(event, orderId, NotificationType.PAYMENT_COMPLETED, "paid"))
                .isInstanceOf(IllegalStateException.class);
    }
}
