package com.example.orderpipeline.events.outbox;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;

/**
 * Outbox health, read from the table at scrape time. A growing unsent count or age means the service is
 * committing events faster than it can publish them, or cannot reach Kafka: the early warning that
 * downstream services are about to go quiet.
 */
public class OutboxMetrics implements MeterBinder {

    private final OutboxRepository repository;

    public OutboxMetrics(OutboxRepository repository) {
        this.repository = repository;
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        Gauge.builder("pipeline.outbox.unsent", repository, OutboxRepository::countUnsent)
                .description("Outbox rows written but not yet published to Kafka")
                .register(registry);
        Gauge.builder("pipeline.outbox.oldest.unsent.age", repository, OutboxRepository::oldestUnsentAgeSeconds)
                .description("Age of the oldest unpublished outbox row; 0 when the outbox is empty")
                .baseUnit("seconds")
                .register(registry);
    }
}
