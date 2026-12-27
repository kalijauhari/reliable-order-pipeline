package com.example.orderpipeline.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.orderpipeline.events.EventCodec;
import com.example.orderpipeline.events.EventEnvelope;
import com.example.orderpipeline.events.PaymentCompleted;
import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.testing.Timeouts;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * The metrics behind the Grafana dashboard: each one is exposed by the services that should have it, and
 * moves when the matching thing happens.
 */
class MetricsIT extends PipelineTestSupport {

    private static final String PROCESSED = "spring_kafka_listener_seconds_count";
    private static final String RETRIES = "pipeline_consumer_retries_total";
    private static final String DEAD_LETTERED = "pipeline_consumer_dead_lettered_total";
    private static final String PAYMENT_DUPLICATES = "payments_events_duplicate_total";

    @Test
    void keyMetricsExistAndMoveWhenEventsFlow() {
        var services = List.of(pipeline.order, pipeline.payment, pipeline.notification);
        var processedBefore = services.stream()
                .map(service -> counter(service, PROCESSED, "result=\"success\"")).toList();

        var orderIds = createOrders(10);
        awaitSettled(orderIds);

        // Messages processed: every service handled at least the ten events of its own step.
        for (int i = 0; i < services.size(); i++) {
            var service = services.get(i);
            var before = processedBefore.get(i);
            await().atMost(Timeouts.EVENTUALLY).untilAsserted(() ->
                    assertThat(counter(service, PROCESSED, "result=\"success\"")).isGreaterThanOrEqualTo(before + 10));
        }

        // Outbox health exists wherever there is an outbox, and is back to empty once everything is published.
        for (var service : List.of(pipeline.order, pipeline.payment)) {
            await().atMost(Timeouts.EVENTUALLY).untilAsserted(() -> {
                assertThat(metric(service, "pipeline_outbox_unsent")).hasValue(0);
                assertThat(metric(service, "pipeline_outbox_oldest_unsent_age_seconds")).hasValue(0);
            });
        }

        // Duplicates skipped (an existing counter): the same event delivered again.
        var duplicatesBefore = counter(pipeline.payment, PAYMENT_DUPLICATES);
        var storedEvent = pipeline.orderDb.queryForObject(
                "SELECT payload FROM outbox_events WHERE aggregate_id = ?", String.class, orderIds.get(0));
        KafkaTestClient.send(Topics.ORDER_CREATED, null, orderIds.get(0).toString(), storedEvent);
        KafkaTestClient.awaitGroupCaughtUp("payment-service", Topics.ORDER_CREATED);
        assertThat(counter(pipeline.payment, PAYMENT_DUPLICATES)).isEqualTo(duplicatesBefore + 1);

        // Retries and dead letters: a payment event for an order that does not exist can never succeed, so
        // order-service retries it twice (the e2e retry setting) and then dead-letters it.
        assertThat(metric(pipeline.order, DEAD_LETTERED, "topic=\"payment.completed\"")).isPresent();
        var retriesBefore = counter(pipeline.order, RETRIES);
        var deadLetteredBefore = counter(pipeline.order, DEAD_LETTERED, "topic=\"payment.completed\"");
        var unknownOrderId = UUID.randomUUID();
        KafkaTestClient.send(Topics.PAYMENT_COMPLETED, null, unknownOrderId.toString(), new EventCodec().serialize(
                EventEnvelope.create("e2e-metrics", new PaymentCompleted(unknownOrderId))));

        await().atMost(Timeouts.EVENTUALLY).untilAsserted(() ->
                assertThat(counter(pipeline.order, DEAD_LETTERED, "topic=\"payment.completed\""))
                        .isEqualTo(deadLetteredBefore + 1));
        assertThat(counter(pipeline.order, RETRIES)).isEqualTo(retriesBefore + 2);
    }
}
