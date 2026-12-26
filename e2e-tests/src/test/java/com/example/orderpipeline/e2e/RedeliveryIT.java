package com.example.orderpipeline.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.orderpipeline.events.Topics;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Crashes make redelivery likely but not certain, so this test forces it: every event of a finished order
 * is published to Kafka again, once unchanged and once under a new eventId (a replay or a buggy upstream).
 * The consumers must absorb all of it.
 */
class RedeliveryIT extends PipelineTestSupport {

    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void replayedEventsChangeNothing() throws Exception {
        var orderId = createOrder("e2e-redelivery-" + UUID.randomUUID()).orElseThrow();
        awaitSettled(List.of(orderId));
        assertExactlyOneEffectPerOrder(List.of(orderId));

        var storedEvents = new ArrayList<>(pipeline.orderDb.queryForList(
                "SELECT topic, payload FROM outbox_events WHERE aggregate_id = ?", orderId));
        storedEvents.addAll(pipeline.paymentDb.queryForList(
                "SELECT topic, payload FROM outbox_events WHERE aggregate_id = ?", orderId));
        assertThat(storedEvents).hasSize(2);
        for (var event : storedEvents) {
            var topic = (String) event.get("topic");
            var payload = (String) event.get("payload");
            KafkaTestClient.send(topic, null, orderId.toString(), payload);
            KafkaTestClient.send(topic, null, orderId.toString(), withNewEventId(payload));
        }

        // Committed offsets only advance after a record has been handled, so zero lag means all copies were seen.
        KafkaTestClient.awaitGroupCaughtUp("payment-service", Topics.ORDER_CREATED);
        for (var topic : List.of(Topics.PAYMENT_COMPLETED, Topics.PAYMENT_FAILED)) {
            KafkaTestClient.awaitGroupCaughtUp("order-service", topic);
            KafkaTestClient.awaitGroupCaughtUp("notification-service", topic);
        }

        assertExactlyOneEffectPerOrder(List.of(orderId));
        assertThat(pipeline.paymentDb.queryForObject(
                "SELECT count(*) FROM payments WHERE order_id = ?", Long.class, orderId)).isEqualTo(1);
        assertNothingDeadLettered(List.of(orderId));
    }

    private static String withNewEventId(String eventJson) throws Exception {
        var event = (ObjectNode) JSON.readTree(eventJson);
        event.put("eventId", UUID.randomUUID().toString());
        return JSON.writeValueAsString(event);
    }
}
