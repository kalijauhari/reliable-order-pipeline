package com.example.orderpipeline.notification;

import static org.awaitility.Awaitility.await;

import com.example.orderpipeline.events.EventCodec;
import com.example.orderpipeline.events.EventEnvelope;
import com.example.orderpipeline.events.PaymentCompleted;
import com.example.orderpipeline.events.PaymentFailed;
import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.testing.Timeouts;
import com.example.orderpipeline.notification.processing.NotificationSender;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

/** Helpers for integration tests that run the whole notification service, Kafka listeners included. */
@TestPropertySource(properties = "spring.kafka.listener.auto-startup=true")
abstract class NotificationTestSupport extends IntegrationTestBase {

    @Autowired
    protected JdbcTemplate jdbc;

    @Autowired
    protected KafkaTemplate<String, String> kafka;

    @Autowired
    protected EventCodec codec;

    @Autowired
    protected MeterRegistry meters;

    /** A spy, so tests can count "sends" and make them fail while the real logging still runs. */
    @MockitoSpyBean
    protected NotificationSender sender;

    @BeforeEach
    void cleanTables() {
        jdbc.execute("TRUNCATE notifications, processed_messages");
    }

    protected EventEnvelope<PaymentCompleted> paymentCompleted(UUID orderId) {
        return EventEnvelope.create("corr-" + orderId, new PaymentCompleted(orderId));
    }

    protected EventEnvelope<PaymentFailed> paymentFailed(UUID orderId) {
        return EventEnvelope.create("corr-" + orderId, new PaymentFailed(orderId, "card declined"));
    }

    /** Keyed by order id, like the real publisher, so events for one order stay in order. */
    protected void send(String topic, UUID orderId, EventEnvelope<?> event) {
        kafka.send(topic, orderId.toString(), codec.serialize(event));
    }

    protected void awaitNotificationFor(UUID orderId) {
        await().atMost(Timeouts.EVENTUALLY).until(() -> notificationCount(orderId) == 1);
    }

    protected void awaitCounterAtLeast(String name, double value) {
        await().atMost(Timeouts.EVENTUALLY).until(() -> counter(name) >= value);
    }

    protected long notificationCount(UUID orderId) {
        return jdbc.queryForObject("SELECT count(*) FROM notifications WHERE order_id = ?", Long.class, orderId);
    }

    protected long processedCount(UUID eventId) {
        return jdbc.queryForObject("SELECT count(*) FROM processed_messages WHERE event_id = ?", Long.class, eventId);
    }

    protected double counter(String name) {
        return meters.get(name).counter().count();
    }
}
