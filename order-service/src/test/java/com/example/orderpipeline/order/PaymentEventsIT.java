package com.example.orderpipeline.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.orderpipeline.events.EventEnvelope;
import com.example.orderpipeline.events.PaymentCompleted;
import com.example.orderpipeline.events.PaymentFailed;
import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.testing.Timeouts;
import com.example.orderpipeline.events.testing.TopicReader;
import com.example.orderpipeline.order.domain.Order;
import com.example.orderpipeline.order.domain.OrderRepository;
import com.example.orderpipeline.order.domain.OrderStatus;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.TestPropertySource;

@TestPropertySource(properties = "spring.kafka.listener.auto-startup=true")
class PaymentEventsIT extends IntegrationTestBase {

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private OrderRepository orders;

    @Autowired
    private KafkaTemplate<String, String> kafka;

    @Autowired
    private com.example.orderpipeline.events.EventCodec codec;

    @Autowired
    private MeterRegistry meters;

    @BeforeEach
    void cleanTables() {
        jdbc.execute("TRUNCATE orders, outbox_events, processed_messages");
    }

    private UUID insertOrder() {
        var id = UUID.randomUUID();
        orders.insert(new Order(id, "customer", BigDecimal.TEN, OrderStatus.CREATED, null, null));
        return id;
    }

    private OrderStatus statusOf(UUID orderId) {
        return orders.findById(orderId).orElseThrow().status();
    }

    private void send(String topic, UUID orderId, EventEnvelope<?> event) {
        kafka.send(topic, orderId.toString(), codec.serialize(event));
    }

    private double count(String meter) {
        var counter = meters.find(meter).counter();
        return counter == null ? 0 : counter.count();
    }

    // Requirement test (1): the same event delivered twice produces exactly one side effect.
    @Test
    void sameEventDeliveredTwiceChangesTheOrderOnce() {
        var orderId = insertOrder();
        var event = EventEnvelope.create("corr-dup", new PaymentCompleted(orderId));
        double duplicatesBefore = count("orders.payment.events.duplicate");

        send(Topics.PAYMENT_COMPLETED, orderId, event);
        send(Topics.PAYMENT_COMPLETED, orderId, event);

        await().atMost(Timeouts.EVENTUALLY).untilAsserted(() ->
                assertThat(count("orders.payment.events.duplicate")).isEqualTo(duplicatesBefore + 1));
        assertThat(statusOf(orderId)).isEqualTo(OrderStatus.PAID);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM processed_messages WHERE event_id = ?",
                Long.class, event.eventId())).isEqualTo(1);
    }

    @Test
    void paymentFailedMovesCreatedOrderToPaymentFailed() {
        var orderId = insertOrder();

        send(Topics.PAYMENT_FAILED, orderId,
                EventEnvelope.create("corr-fail", new PaymentFailed(orderId, "card declined")));

        await().atMost(Timeouts.EVENTUALLY).untilAsserted(() ->
                assertThat(statusOf(orderId)).isEqualTo(OrderStatus.PAYMENT_FAILED));
    }

    @Test
    void conflictingLaterOutcomeDoesNotOverwriteAFinalStatus() {
        var orderId = insertOrder();
        double rejectedBefore = count("orders.payment.events.rejected_transition");
        send(Topics.PAYMENT_COMPLETED, orderId, EventEnvelope.create("c1", new PaymentCompleted(orderId)));
        await().atMost(Timeouts.EVENTUALLY).untilAsserted(() ->
                assertThat(statusOf(orderId)).isEqualTo(OrderStatus.PAID));

        send(Topics.PAYMENT_FAILED, orderId, EventEnvelope.create("c2", new PaymentFailed(orderId, "late")));

        await().atMost(Timeouts.EVENTUALLY).untilAsserted(() ->
                assertThat(count("orders.payment.events.rejected_transition")).isEqualTo(rejectedBefore + 1));
        assertThat(statusOf(orderId)).isEqualTo(OrderStatus.PAID);
    }

    @Test
    void eventForAnUnknownOrderIsRetriedThenDeadLettered() {
        var unknownOrder = UUID.randomUUID();
        var event = EventEnvelope.create("corr-missing", new PaymentCompleted(unknownOrder));

        send(Topics.PAYMENT_COMPLETED, unknownOrder, event);

        var deadLettered = TopicReader.read(Topics.deadLetterOf(Topics.PAYMENT_COMPLETED),
                r -> r.value().contains(event.eventId().toString()), 1, Timeouts.EVENTUALLY);
        assertThat(deadLettered).hasSize(1);
        // The original payload is preserved byte for byte so it can be replayed.
        assertThat(deadLettered.get(0).value()).isEqualTo(codec.serialize(event));
        // Every failed attempt rolled back its marker, so a replay after the order exists is processed.
        assertThat(jdbc.queryForObject("SELECT count(*) FROM processed_messages WHERE event_id = ?",
                Long.class, event.eventId())).isZero();
    }

    @Test
    void poisonMessageGoesStraightToTheDeadLetterTopic() {
        var key = UUID.randomUUID().toString();

        kafka.send(Topics.PAYMENT_FAILED, key, "this is {not valid json");

        var deadLettered = TopicReader.read(Topics.deadLetterOf(Topics.PAYMENT_FAILED),
                r -> key.equals(r.key()), 1, Timeouts.EVENTUALLY);
        assertThat(deadLettered).hasSize(1);
        assertThat(deadLettered.get(0).value()).isEqualTo("this is {not valid json");
    }
}
