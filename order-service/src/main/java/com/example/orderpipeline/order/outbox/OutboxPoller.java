package com.example.orderpipeline.order.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Drives {@link OutboxPublisher} on a fixed delay. Can be switched off so tests can drive it by hand. */
@Component
@ConditionalOnProperty(name = "pipeline.outbox.poller-enabled", havingValue = "true", matchIfMissing = true)
public class OutboxPoller {

    private static final Logger log = LoggerFactory.getLogger(OutboxPoller.class);

    private final OutboxPublisher publisher;
    private final OutboxProperties properties;

    public OutboxPoller(OutboxPublisher publisher, OutboxProperties properties) {
        this.publisher = publisher;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${pipeline.outbox.poll-interval-ms:500}")
    public void poll() {
        try {
            // A full batch means more rows are probably waiting, so keep draining before sleeping.
            while (publisher.publishBatch() == properties.batchSize()) {
                log.debug("Outbox batch was full, polling again immediately");
            }
        } catch (RuntimeException e) {
            log.warn("Outbox batch failed and was rolled back; it will be retried on the next poll", e);
        }
    }
}
