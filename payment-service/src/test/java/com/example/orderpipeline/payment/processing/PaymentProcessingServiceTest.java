package com.example.orderpipeline.payment.processing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.example.orderpipeline.events.EventEnvelope;
import com.example.orderpipeline.events.OrderCreated;
import com.example.orderpipeline.events.PaymentCompleted;
import com.example.orderpipeline.events.PaymentFailed;
import com.example.orderpipeline.events.ProcessedMessages;
import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.outbox.OutboxService;
import com.example.orderpipeline.payment.domain.Payment;
import com.example.orderpipeline.payment.domain.PaymentRepository;
import com.example.orderpipeline.payment.domain.PaymentStatus;
import com.example.orderpipeline.payment.simulation.PaymentSimulator;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.math.BigDecimal;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class PaymentProcessingServiceTest {

    private final ProcessedMessages processedMessages = mock(ProcessedMessages.class);
    private final PaymentRepository payments = mock(PaymentRepository.class);
    private final OutboxService outbox = mock(OutboxService.class);
    private final PaymentSimulator simulator = mock(PaymentSimulator.class);
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final PaymentProcessingService service =
            new PaymentProcessingService(processedMessages, payments, outbox, simulator, meters);

    private final UUID orderId = UUID.randomUUID();
    private final EventEnvelope<OrderCreated> event =
            EventEnvelope.create("corr-1", new OrderCreated(orderId, "customer-1", new BigDecimal("25.00")));

    @BeforeEach
    void firstDeliveryAndFreshOrderByDefault() {
        when(processedMessages.markProcessed(event.eventId())).thenReturn(true);
        when(payments.insertIfAbsent(any())).thenReturn(true);
    }

    @Test
    void approvedPaymentIsStoredAsCompletedAndPaymentCompletedIsQueuedWithTheSameCorrelationId() {
        when(simulator.approves()).thenReturn(true);

        service.process(event);

        var stored = ArgumentCaptor.forClass(Payment.class);
        verify(payments).insertIfAbsent(stored.capture());
        assertThat(stored.getValue().status()).isEqualTo(PaymentStatus.COMPLETED);
        assertThat(stored.getValue().orderId()).isEqualTo(orderId);
        verify(outbox).append(eq(Topics.PAYMENT_COMPLETED), eq(orderId), eq("corr-1"),
                eq(new PaymentCompleted(orderId)));
    }

    @Test
    void declinedPaymentIsStoredAsFailedAndPaymentFailedIsQueued() {
        when(simulator.approves()).thenReturn(false);

        service.process(event);

        var stored = ArgumentCaptor.forClass(Payment.class);
        verify(payments).insertIfAbsent(stored.capture());
        assertThat(stored.getValue().status()).isEqualTo(PaymentStatus.FAILED);
        verify(outbox).append(eq(Topics.PAYMENT_FAILED), eq(orderId), eq("corr-1"),
                eq(new PaymentFailed(orderId, PaymentSimulator.DECLINE_REASON)));
    }

    @Test
    void alreadyProcessedEventDoesNothingElse() {
        when(processedMessages.markProcessed(event.eventId())).thenReturn(false);

        service.process(event);

        verifyNoInteractions(payments, outbox, simulator);
        assertThat(meters.counter("payments.events.duplicate").count()).isEqualTo(1);
    }

    @Test
    void secondEventForTheSameOrderIsSkippedWithoutThrowingAndPublishesNothing() {
        when(simulator.approves()).thenReturn(true);
        when(payments.insertIfAbsent(any())).thenReturn(false);

        service.process(event);

        verify(outbox, never()).append(any(), any(), any(), any());
        assertThat(meters.counter("payments.orders.duplicate").count()).isEqualTo(1);
    }
}
