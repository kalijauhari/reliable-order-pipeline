package com.example.orderpipeline.payment;

import static org.awaitility.Awaitility.await;

import com.example.orderpipeline.events.EventCodec;
import com.example.orderpipeline.events.EventEnvelope;
import com.example.orderpipeline.events.OrderCreated;
import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.testing.Timeouts;
import com.example.orderpipeline.payment.simulation.PaymentSimulator;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

/**
 * Helpers for integration tests that run the whole payment service: the Kafka listener and the outbox
 * poller are both on, so the service behaves as it does in production.
 */
@TestPropertySource(properties = {
        "spring.kafka.listener.auto-startup=true",
        "pipeline.outbox.poller-enabled=true",
        "pipeline.outbox.poll-interval-ms=200"
})
abstract class PaymentTestSupport extends IntegrationTestBase {

    @Autowired
    protected JdbcTemplate jdbc;

    @Autowired
    protected KafkaTemplate<String, String> kafka;

    @Autowired
    protected EventCodec codec;

    @Autowired
    protected MeterRegistry meters;

    /** Stands in for the payment gateway, so tests decide the outcome and can count gateway calls. */
    @MockitoBean
    protected PaymentSimulator simulator;

    @BeforeEach
    void cleanTables() {
        jdbc.execute("TRUNCATE payments, outbox_events, processed_messages");
    }

    protected EventEnvelope<OrderCreated> newOrderEvent() {
        var orderId = UUID.randomUUID();
        return EventEnvelope.create("corr-" + orderId,
                new OrderCreated(orderId, "customer-1", new BigDecimal("25.00")));
    }

    /** Same order, new eventId: what a buggy or replaying upstream could produce. */
    protected EventEnvelope<OrderCreated> anotherEventForTheSameOrder(EventEnvelope<OrderCreated> original) {
        return EventEnvelope.create("corr-again", original.payload());
    }

    /** Keyed by order id, like the real publisher, so events for one order stay in order. */
    protected void send(EventEnvelope<OrderCreated> event) {
        kafka.send(Topics.ORDER_CREATED, event.payload().orderId().toString(), codec.serialize(event));
    }

    protected void awaitPaymentFor(UUID orderId) {
        await().atMost(Timeouts.EVENTUALLY).until(() -> paymentCount(orderId) == 1);
    }

    protected void awaitCounterAtLeast(String name, double value) {
        await().atMost(Timeouts.EVENTUALLY).until(() -> counter(name) >= value);
    }

    protected long paymentCount(UUID orderId) {
        return jdbc.queryForObject("SELECT count(*) FROM payments WHERE order_id = ?", Long.class, orderId);
    }

    protected long outboxCount(UUID orderId) {
        return jdbc.queryForObject("SELECT count(*) FROM outbox_events WHERE aggregate_id = ?", Long.class, orderId);
    }

    protected long processedCount(UUID eventId) {
        return jdbc.queryForObject("SELECT count(*) FROM processed_messages WHERE event_id = ?", Long.class, eventId);
    }

    protected double counter(String name) {
        return meters.get(name).counter().count();
    }

    /** A real database failure for the outbox step: NOT VALID skips existing rows but rejects every new one. */
    protected void rejectOutboxInserts() {
        jdbc.execute("ALTER TABLE outbox_events ADD CONSTRAINT reject_all CHECK (false) NOT VALID");
    }

    protected void allowOutboxInserts() {
        jdbc.execute("ALTER TABLE outbox_events DROP CONSTRAINT IF EXISTS reject_all");
    }
}
