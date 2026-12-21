package com.example.orderpipeline.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.orderpipeline.events.EventCodec;
import com.example.orderpipeline.events.PaymentCompleted;
import com.example.orderpipeline.events.PaymentFailed;
import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.testing.Timeouts;
import com.example.orderpipeline.events.testing.TopicReader;
import org.junit.jupiter.api.Test;

class PaymentProcessingIT extends PaymentTestSupport {

    @Test
    void approvedOrderIsPaidAndPaymentCompletedIsPublishedKeyedByOrderIdWithTheSameCorrelationId() {
        when(simulator.approves()).thenReturn(true);
        var event = newOrderEvent();
        var orderId = event.payload().orderId();

        send(event);

        awaitPaymentFor(orderId);
        var published = TopicReader.read(Topics.PAYMENT_COMPLETED,
                r -> orderId.toString().equals(r.key()), 1, Timeouts.EVENTUALLY);
        assertThat(published).hasSize(1);
        var result = codec.deserialize(published.get(0).value(), PaymentCompleted.class);
        assertThat(result.payload().orderId()).isEqualTo(orderId);
        assertThat(result.correlationId()).isEqualTo(event.correlationId());
        assertThat(result.eventId()).isNotEqualTo(event.eventId());
        assertThat(jdbc.queryForObject("SELECT status FROM payments WHERE order_id = ?", String.class, orderId))
                .isEqualTo("COMPLETED");
    }

    @Test
    void declinedOrderIsStoredAsFailedAndPaymentFailedIsPublished() {
        when(simulator.approves()).thenReturn(false);
        var event = newOrderEvent();
        var orderId = event.payload().orderId();

        send(event);

        awaitPaymentFor(orderId);
        var published = TopicReader.read(Topics.PAYMENT_FAILED,
                r -> orderId.toString().equals(r.key()), 1, Timeouts.EVENTUALLY);
        assertThat(published).hasSize(1);
        var result = codec.deserialize(published.get(0).value(), PaymentFailed.class);
        assertThat(result.payload().orderId()).isEqualTo(orderId);
        assertThat(result.payload().reason()).isNotBlank();
        assertThat(jdbc.queryForObject("SELECT status FROM payments WHERE order_id = ?", String.class, orderId))
                .isEqualTo("FAILED");
    }

    /**
     * Requirement test 1: the same event delivered twice produces exactly one side effect.
     *
     * <p>Written to fail if the processed_messages guard is removed. UNIQUE(order_id) alone would still
     * leave a single payment row, so the assertions look at what only the event-level guard prevents:
     * the second delivery must not reach the payment gateway at all, and must be counted as a duplicate
     * event rather than a duplicate order.
     */
    @Test
    void sameEventDeliveredTwiceReachesThePaymentGatewayOnlyOnce() {
        when(simulator.approves()).thenReturn(true);
        double duplicateEventsBefore = counter("payments.events.duplicate");
        double duplicateOrdersBefore = counter("payments.orders.duplicate");
        var event = newOrderEvent();
        var orderId = event.payload().orderId();

        send(event);
        send(event);

        awaitCounterAtLeast("payments.events.duplicate", duplicateEventsBefore + 1);
        assertThat(counter("payments.events.duplicate")).isEqualTo(duplicateEventsBefore + 1);
        verify(simulator, times(1)).approves();
        assertThat(counter("payments.orders.duplicate")).isEqualTo(duplicateOrdersBefore);
        assertThat(paymentCount(orderId)).isEqualTo(1);
        assertThat(outboxCount(orderId)).isEqualTo(1);
        assertThat(processedCount(event.eventId())).isEqualTo(1);
    }

    @Test
    void secondEventForTheSameOrderWithADifferentEventIdIsSkippedNotThrown() {
        when(simulator.approves()).thenReturn(true);
        double duplicateOrdersBefore = counter("payments.orders.duplicate");
        var first = newOrderEvent();
        var second = anotherEventForTheSameOrder(first);
        var orderId = first.payload().orderId();

        send(first);
        send(second);

        awaitCounterAtLeast("payments.orders.duplicate", duplicateOrdersBefore + 1);
        assertThat(paymentCount(orderId)).isEqualTo(1);
        assertThat(outboxCount(orderId)).isEqualTo(1);
        // A thrown exception would have rolled the marker back; a skip commits it so the event is final.
        assertThat(processedCount(second.eventId())).isEqualTo(1);
    }
}
