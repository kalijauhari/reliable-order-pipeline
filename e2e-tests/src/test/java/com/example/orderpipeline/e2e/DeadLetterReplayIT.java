package com.example.orderpipeline.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.testing.Timeouts;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Dead-letter, fix the cause, replay: the operator workflow, against the real services. */
class DeadLetterReplayIT extends PipelineTestSupport {

    private static final ObjectMapper JSON = new ObjectMapper();

    private record DeadLetteredOrder(UUID orderId, JsonNode deadLetter) {
    }

    @Test
    void anOrderThatWasDeadLetteredCompletesAfterTheCauseIsFixedAndTheEventReplayed() {
        var order = deadLetterAnOrder();
        assertThat(pipeline.orderDb.queryForObject("SELECT status FROM orders WHERE id = ?", String.class,
                order.orderId())).isEqualTo("CREATED");
        assertThat(pipeline.paymentDb.queryForObject(
                "SELECT count(*) FROM payments WHERE order_id = ?", Long.class, order.orderId())).isZero();

        assertThat(replay(order.deadLetter()).statusCode()).isEqualTo(200);

        awaitSettled(List.of(order.orderId()));
        assertExactlyOneEffectPerOrder(List.of(order.orderId()));
    }

    @Test
    void replayingAnAlreadyProcessedEventAgainIsSkippedAsADuplicate() {
        var order = deadLetterAnOrder();
        assertThat(replay(order.deadLetter()).statusCode()).isEqualTo(200);
        awaitSettled(List.of(order.orderId()));

        // Kafka cannot delete the dead letter, so it is still there and replaying it again is allowed.
        var duplicatesBefore = counter(pipeline.payment, "payments_events_duplicate_total");
        assertThat(replay(order.deadLetter()).statusCode()).isEqualTo(200);
        KafkaTestClient.awaitGroupCaughtUp("payment-service", Topics.ORDER_CREATED);

        assertThat(counter(pipeline.payment, "payments_events_duplicate_total")).isGreaterThan(duplicatesBefore);
        assertExactlyOneEffectPerOrder(List.of(order.orderId()));
    }

    /**
     * Creates an order whose payment processing fails until the fault is removed. The fault is a real
     * database error: every outbox insert is rejected, so the transaction that would write the payment
     * rolls back. Returns once the order's event is dead-lettered and the fault is fixed.
     */
    private DeadLetteredOrder deadLetterAnOrder() {
        pipeline.paymentDb.execute("ALTER TABLE outbox_events ADD CONSTRAINT reject_all CHECK (false) NOT VALID");
        try {
            var orderId = createOrder("e2e-dlt-" + UUID.randomUUID()).orElseThrow();
            var deadLetter = await().atMost(Timeouts.EVENTUALLY)
                    .until(() -> findDeadLetter(orderId), Optional::isPresent).orElseThrow();
            return new DeadLetteredOrder(orderId, deadLetter);
        } finally {
            pipeline.paymentDb.execute("ALTER TABLE outbox_events DROP CONSTRAINT IF EXISTS reject_all");
        }
    }

    private Optional<JsonNode> findDeadLetter(UUID orderId) throws Exception {
        var body = get(pipeline.payment.baseUrl() + "/admin/dlt?limit=1000").body();
        for (var letter : JSON.readTree(body)) {
            if (letter.get("value").asText().contains(orderId.toString())) {
                return Optional.of(letter);
            }
        }
        return Optional.empty();
    }

    private HttpResponse<String> replay(JsonNode deadLetter) {
        return post(pipeline.payment.baseUrl() + "/admin/dlt/replay"
                + "?topic=" + deadLetter.get("deadLetterTopic").asText()
                + "&partition=" + deadLetter.get("partition").asInt()
                + "&offset=" + deadLetter.get("offset").asLong());
    }
}
