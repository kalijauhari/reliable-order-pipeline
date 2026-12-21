package com.example.orderpipeline.order.outbox;

import com.example.orderpipeline.events.Correlation;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Transactional outbox, publish side. One call = one DB transaction that claims a batch, publishes it,
 * and marks it sent.
 *
 * <p>Delivery guarantee is at-least-once, by design:
 * <ul>
 *   <li>Each send blocks until the broker acknowledges it (acks=all). Any failure or timeout throws, the
 *       transaction rolls back, and the rows stay unsent to be retried.</li>
 *   <li>If the process dies after Kafka accepted a record but before the commit, the row is still unsent
 *       and will be published again. That duplicate is harmless because consumers deduplicate on eventId.</li>
 *   <li>Rows already published earlier in a failed batch are re-sent as well, for the same reason.</li>
 * </ul>
 */
@Service
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxRepository repository;
    private final KafkaTemplate<String, String> kafka;
    private final OutboxProperties properties;

    public OutboxPublisher(OutboxRepository repository, KafkaTemplate<String, String> kafka,
                           OutboxProperties properties) {
        this.repository = repository;
        this.kafka = kafka;
        this.properties = properties;
    }

    /** @return the number of events published and marked sent */
    @Transactional
    public int publishBatch() {
        var events = repository.claimUnsent(properties.batchSize());
        for (var event : events) {
            Correlation.set(event.correlationId());
            try {
                publish(event);
                repository.markSent(event.id());
                log.info("Published outbox event {} to {}", event.eventId(), event.topic());
            } finally {
                Correlation.clear();
            }
        }
        return events.size();
    }

    // Keyed by aggregate id so all events of one order land on the same partition, in order.
    private void publish(OutboxEvent event) {
        try {
            kafka.send(event.topic(), event.aggregateId().toString(), event.payload())
                    .get(properties.sendTimeoutMs(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new OutboxPublishException("Interrupted while publishing event " + event.eventId(), e);
        } catch (ExecutionException | TimeoutException e) {
            throw new OutboxPublishException("Kafka did not acknowledge event " + event.eventId(), e);
        }
    }
}
