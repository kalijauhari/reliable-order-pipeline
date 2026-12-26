package com.example.orderpipeline.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.orderpipeline.events.EventCodec;
import com.example.orderpipeline.events.EventEnvelope;
import com.example.orderpipeline.events.PaymentCompleted;
import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.testing.Timeouts;
import com.example.orderpipeline.events.testing.TopicReader;
import java.util.UUID;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** Messages that can never succeed end up in a dead-letter topic and do not hold up the healthy traffic. */
class PoisonMessageIT extends PipelineTestSupport {

    private static final String GARBAGE = "this is {not valid json";

    @Test
    void poisonMessagesAreDeadLetteredAndHealthyOrdersStillFlow() {
        // One poison record in every partition of order.created, queued ahead of the healthy orders, so a
        // consumer that got stuck on poison would block them.
        var poisonKeys = IntStream.range(0, 3).mapToObj(partition -> {
            var key = "poison-" + UUID.randomUUID();
            KafkaTestClient.send(Topics.ORDER_CREATED, partition, key, GARBAGE);
            return key;
        }).toList();

        // Well-formed but unprocessable: the order does not exist, so order-service retries and then gives up.
        var unknownOrderId = UUID.randomUUID();
        var unknownOrderEvent = new EventCodec().serialize(
                EventEnvelope.create("e2e-poison", new PaymentCompleted(unknownOrderId)));
        KafkaTestClient.send(Topics.PAYMENT_COMPLETED, null, unknownOrderId.toString(), unknownOrderEvent);

        var orderIds = createOrders(20);
        awaitSettled(orderIds);
        assertExactlyOneEffectPerOrder(orderIds);

        var deadLettered = TopicReader.read(Topics.deadLetterOf(Topics.ORDER_CREATED),
                record -> poisonKeys.contains(record.key()), poisonKeys.size(), Timeouts.EVENTUALLY);
        assertThat(deadLettered).hasSize(3).allSatisfy(record -> assertThat(record.value()).isEqualTo(GARBAGE));

        var unknownOrderDeadLetters = TopicReader.read(Topics.deadLetterOf(Topics.PAYMENT_COMPLETED),
                record -> record.value().contains(unknownOrderId.toString()), 1, Timeouts.EVENTUALLY);
        assertThat(unknownOrderDeadLetters).hasSize(1);
        assertThat(unknownOrderDeadLetters.get(0).value()).isEqualTo(unknownOrderEvent);
    }
}
