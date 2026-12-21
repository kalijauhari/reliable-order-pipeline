package com.example.orderpipeline.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.testing.Timeouts;
import com.example.orderpipeline.events.testing.TopicReader;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class PaymentFailureHandlingIT extends PaymentTestSupport {

    @AfterEach
    void restoreOutboxTable() {
        allowOutboxInserts();
    }

    @Test
    void transientFailureIsRetriedAndThenSucceedsWithoutDeadLettering() {
        when(simulator.approves()).thenThrow(new IllegalStateException("gateway down")).thenReturn(true);
        var event = newOrderEvent();
        var orderId = event.payload().orderId();

        send(event);

        awaitPaymentFor(orderId);
        verify(simulator, times(2)).approves();
        assertThat(processedCount(event.eventId())).isEqualTo(1);
        assertThat(TopicReader.read(Topics.deadLetterOf(Topics.ORDER_CREATED),
                r -> r.value().contains(event.eventId().toString()), 1, java.time.Duration.ofSeconds(3))).isEmpty();
    }

    @Test
    void persistentFailureIsRetriedThenDeadLetteredAndLeavesNoPartialState() {
        // The payment row is inserted before the outbox insert fails, so this proves the three writes
        // (marker, payment, outbox) really are one transaction.
        when(simulator.approves()).thenReturn(true);
        rejectOutboxInserts();
        var event = newOrderEvent();
        var orderId = event.payload().orderId();

        send(event);

        var deadLettered = TopicReader.read(Topics.deadLetterOf(Topics.ORDER_CREATED),
                r -> r.value().contains(event.eventId().toString()), 1, Timeouts.EVENTUALLY);
        assertThat(deadLettered).hasSize(1);
        // Original bytes are preserved, so the record can be replayed unchanged.
        assertThat(deadLettered.get(0).value()).isEqualTo(codec.serialize(event));
        // One initial attempt plus the two configured retries.
        verify(simulator, times(3)).approves();
        assertThat(paymentCount(orderId)).isZero();
        assertThat(outboxCount(orderId)).isZero();
        assertThat(processedCount(event.eventId())).isZero();
    }

    @Test
    void poisonMessageGoesStraightToTheDeadLetterTopicWithoutRetries() {
        var key = UUID.randomUUID().toString();

        kafka.send(Topics.ORDER_CREATED, key, "this is {not valid json");

        var deadLettered = TopicReader.read(Topics.deadLetterOf(Topics.ORDER_CREATED),
                r -> key.equals(r.key()), 1, Timeouts.EVENTUALLY);
        assertThat(deadLettered).hasSize(1);
        assertThat(deadLettered.get(0).value()).isEqualTo("this is {not valid json");
        verify(simulator, times(0)).approves();
    }
}
