package com.example.orderpipeline.order;

import com.example.orderpipeline.events.EventCodec;
import com.example.orderpipeline.events.EventEnvelope;
import com.example.orderpipeline.events.OrderCreated;
import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.outbox.OutboxRepository;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

/** Database access shared by the integration tests that work with orders and the outbox. */
abstract class OutboxTestSupport extends IntegrationTestBase {

    @Autowired
    protected JdbcTemplate jdbc;

    @Autowired
    protected OutboxRepository outboxRepository;

    @Autowired
    protected EventCodec codec;

    @BeforeEach
    void cleanTables() {
        jdbc.execute("TRUNCATE orders, outbox_events, processed_messages");
    }

    /** Inserts an unsent order.created outbox row and returns its event. */
    protected EventEnvelope<OrderCreated> seedOutboxRow() {
        var payload = new OrderCreated(UUID.randomUUID(), "customer", BigDecimal.TEN);
        var event = EventEnvelope.create("corr-" + payload.orderId(), payload);
        outboxRepository.insert(event.eventId(), payload.orderId(), Topics.ORDER_CREATED,
                event.correlationId(), codec.serialize(event));
        return event;
    }

    protected List<EventEnvelope<OrderCreated>> seedOutboxRows(int count) {
        var events = new ArrayList<EventEnvelope<OrderCreated>>();
        for (int i = 0; i < count; i++) {
            events.add(seedOutboxRow());
        }
        return events;
    }

    protected long unsentCount() {
        return jdbc.queryForObject("SELECT count(*) FROM outbox_events WHERE sent_at IS NULL", Long.class);
    }
}
