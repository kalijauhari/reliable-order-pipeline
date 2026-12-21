package com.example.orderpipeline.order.outbox;

import com.example.orderpipeline.events.EventCodec;
import com.example.orderpipeline.events.EventEnvelope;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Transactional outbox, write side.
 *
 * <p>Why it exists: saving an order and publishing to Kafka are two systems, and there is no atomic
 * commit across them. If we published first and the DB write failed (or vice versa), the database and the
 * event stream would disagree. Instead the event is written to an outbox table in the same DB transaction
 * as the order, so both commit or neither does. A separate {@link OutboxPublisher} later moves the rows
 * to Kafka.
 */
@Service
public class OutboxService {

    private final OutboxRepository repository;
    private final EventCodec codec;

    public OutboxService(OutboxRepository repository, EventCodec codec) {
        this.repository = repository;
        this.codec = codec;
    }

    /** MANDATORY: refuses to run outside the caller's transaction, which would defeat the pattern. */
    @Transactional(propagation = Propagation.MANDATORY)
    public void append(String topic, UUID aggregateId, String correlationId, Object payload) {
        var envelope = EventEnvelope.create(correlationId, payload);
        repository.insert(envelope.eventId(), aggregateId, topic, correlationId, codec.serialize(envelope));
    }
}
