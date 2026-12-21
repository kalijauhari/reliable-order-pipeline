package com.example.orderpipeline.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.outbox.OutboxProperties;
import com.example.orderpipeline.events.outbox.OutboxPublisher;
import com.example.orderpipeline.events.outbox.OutboxRepository;
import com.example.orderpipeline.events.testing.PipelineContainers;
import com.example.orderpipeline.events.testing.Timeouts;
import com.example.orderpipeline.events.testing.TopicReader;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Requirement test 2: the order-side publisher dies after Kafka accepted the event but before the row is
 * marked sent. The row is republished after the restart, and the consumer still produces one effect.
 *
 * <p>The order side is a separate database holding an outbox table, driven by the same
 * {@link OutboxPublisher} and {@link OutboxRepository} classes that order-service wires up, so the real
 * publish/commit sequence is exercised without making payment-service depend on order-service. The
 * full multi-service version of this scenario belongs to the end-to-end phase.
 */
class OrderPublisherCrashIT extends PaymentTestSupport {

    private static JdbcTemplate orderDb;
    private static TransactionTemplate orderTransaction;

    @BeforeAll
    static void createSeparateOrderDatabase() throws SQLException {
        var postgres = PipelineContainers.POSTGRES;
        var name = "order_side_" + UUID.randomUUID().toString().replace("-", "");
        try (var admin = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             var statement = admin.createStatement()) {
            statement.execute("CREATE DATABASE " + name);
        }
        var dataSource = new DriverManagerDataSource(
                postgres.getJdbcUrl().replace("/" + postgres.getDatabaseName(), "/" + name),
                postgres.getUsername(), postgres.getPassword());
        orderDb = new JdbcTemplate(dataSource);
        orderTransaction = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        orderDb.execute("""
                CREATE TABLE outbox_events (
                    id BIGSERIAL PRIMARY KEY,
                    event_id UUID NOT NULL UNIQUE,
                    aggregate_id UUID NOT NULL,
                    topic VARCHAR(100) NOT NULL,
                    correlation_id VARCHAR(100) NOT NULL,
                    payload TEXT NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    sent_at TIMESTAMPTZ)
                """);
    }

    /** Behaves normally except that the first markSent fails, as if the process died at that moment. */
    private static class CrashesOnceBeforeMarkingSent extends OutboxRepository {

        private final AtomicBoolean crashed = new AtomicBoolean();

        CrashesOnceBeforeMarkingSent(JdbcTemplate jdbc) {
            super(jdbc);
        }

        @Override
        public void markSent(long id) {
            if (crashed.compareAndSet(false, true)) {
                throw new IllegalStateException("simulated crash before markSent");
            }
            super.markSent(id);
        }
    }

    private long unsentOrderEvents() {
        return orderDb.queryForObject("SELECT count(*) FROM outbox_events WHERE sent_at IS NULL", Long.class);
    }

    @Test
    void publisherCrashAfterSendingButBeforeMarkingSentStillProducesExactlyOnePayment() {
        when(simulator.approves()).thenReturn(true);
        double duplicatesBefore = counter("payments.events.duplicate");
        var properties = new OutboxProperties(50, 5_000);
        var event = newOrderEvent();
        var orderId = event.payload().orderId();
        new OutboxRepository(orderDb).insert(event.eventId(), orderId, Topics.ORDER_CREATED,
                event.correlationId(), codec.serialize(event));

        // Crash: Kafka has the event, the transaction rolls back, the row is still unsent.
        var crashingPublisher = new OutboxPublisher(new CrashesOnceBeforeMarkingSent(orderDb), kafka, properties);
        assertThatThrownBy(() -> orderTransaction.execute(status -> crashingPublisher.publishBatch()))
                .hasMessageContaining("simulated crash before markSent");
        assertThat(unsentOrderEvents()).isEqualTo(1);
        awaitPaymentFor(orderId);

        // Restart: a fresh publisher finds the unsent row and publishes it again.
        var restartedPublisher = new OutboxPublisher(new OutboxRepository(orderDb), kafka, properties);
        Integer republished = orderTransaction.execute(status -> restartedPublisher.publishBatch());
        assertThat(republished).isEqualTo(1);
        assertThat(unsentOrderEvents()).isZero();

        // The same eventId really was on the topic twice, and the consumer absorbed the second copy.
        assertThat(TopicReader.read(Topics.ORDER_CREATED,
                r -> r.value().contains(event.eventId().toString()), 2, Timeouts.EVENTUALLY)).hasSize(2);
        awaitCounterAtLeast("payments.events.duplicate", duplicatesBefore + 1);
        assertThat(paymentCount(orderId)).isEqualTo(1);
        assertThat(outboxCount(orderId)).isEqualTo(1);
        verify(simulator, times(1)).approves();
    }
}
