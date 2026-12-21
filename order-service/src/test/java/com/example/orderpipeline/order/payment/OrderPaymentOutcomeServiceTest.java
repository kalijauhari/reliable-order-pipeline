package com.example.orderpipeline.order.payment;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.example.orderpipeline.events.EventEnvelope;
import com.example.orderpipeline.events.PaymentCompleted;
import com.example.orderpipeline.events.ProcessedMessages;
import com.example.orderpipeline.order.domain.Order;
import com.example.orderpipeline.order.domain.OrderNotFoundException;
import com.example.orderpipeline.order.domain.OrderRepository;
import com.example.orderpipeline.order.domain.OrderStatus;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OrderPaymentOutcomeServiceTest {

    private final ProcessedMessages processedMessages = mock(ProcessedMessages.class);
    private final OrderRepository orders = mock(OrderRepository.class);
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final OrderPaymentOutcomeService service =
            new OrderPaymentOutcomeService(processedMessages, orders, meters);

    private final UUID orderId = UUID.randomUUID();
    private final EventEnvelope<PaymentCompleted> event =
            EventEnvelope.create("corr", new PaymentCompleted(orderId));

    @BeforeEach
    void firstDeliveryByDefault() {
        when(processedMessages.markProcessed(event.eventId())).thenReturn(true);
    }

    private Order orderWithStatus(OrderStatus status) {
        return new Order(orderId, "c", BigDecimal.TEN, status, Instant.now(), Instant.now());
    }

    @Test
    void createdOrderIsUpdated() {
        when(orders.findByIdForUpdate(orderId)).thenReturn(Optional.of(orderWithStatus(OrderStatus.CREATED)));

        service.apply(event, orderId, OrderStatus.PAID);

        verify(orders).updateStatus(orderId, OrderStatus.PAID);
    }

    @Test
    void alreadyProcessedEventIsSkippedWithoutTouchingTheOrder() {
        when(processedMessages.markProcessed(event.eventId())).thenReturn(false);

        service.apply(event, orderId, OrderStatus.PAID);

        verifyNoInteractions(orders);
    }

    @Test
    void invalidTransitionIsIgnoredNotFailed() {
        when(orders.findByIdForUpdate(orderId)).thenReturn(Optional.of(orderWithStatus(OrderStatus.PAID)));

        service.apply(event, orderId, OrderStatus.PAYMENT_FAILED);

        verify(orders, never()).updateStatus(any(), any());
    }

    @Test
    void unknownOrderFailsSoTheMessageIsRetriedAndDeadLettered() {
        when(orders.findByIdForUpdate(orderId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.apply(event, orderId, OrderStatus.PAID))
                .isInstanceOf(OrderNotFoundException.class);
    }
}
