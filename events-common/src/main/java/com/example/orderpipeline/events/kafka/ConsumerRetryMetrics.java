package com.example.orderpipeline.events.kafka;

import com.example.orderpipeline.events.Topics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.BackOffExecution;

/**
 * Counts what the consumer error handler does: retries it schedules and records it gives up on. Messages
 * handled successfully and failed delivery attempts are already measured by Spring Kafka itself
 * ({@code spring.kafka.listener}), so they are not duplicated here.
 */
class ConsumerRetryMetrics {

    private final Counter retries;
    private final Map<String, Counter> deadLettered;

    ConsumerRetryMetrics(MeterRegistry registry) {
        this.retries = Counter.builder("pipeline.consumer.retries")
                .description("Retries scheduled after a failed delivery attempt")
                .register(registry);
        // Registered up front so the series exist (at zero) before the first failure.
        this.deadLettered = List.of(Topics.ORDER_CREATED, Topics.PAYMENT_COMPLETED, Topics.PAYMENT_FAILED).stream()
                .collect(Collectors.toMap(Function.identity(), topic -> Counter.builder("pipeline.consumer.dead.lettered")
                        .description("Records published to the dead-letter topic after exhausting retries")
                        .tag("topic", topic)
                        .register(registry)));
    }

    /**
     * Counts a retry each time the back-off hands out another wait, i.e. whenever the record will be retried.
     * Spring's {@code DefaultErrorHandler} starts the back-off once when it is built, only to learn whether
     * retries are enabled at all; that probe is not a retry and is left uncounted.
     */
    BackOff countingRetriesOf(BackOff backOff) {
        var probed = new AtomicBoolean();
        return () -> {
            BackOffExecution execution = backOff.start();
            if (!probed.getAndSet(true)) {
                return execution;
            }
            return () -> {
                long next = execution.nextBackOff();
                if (next != BackOffExecution.STOP) {
                    retries.increment();
                }
                return next;
            };
        };
    }

    RetryListener countingDeadLetters() {
        return new RetryListener() {
            @Override
            public void failedDelivery(ConsumerRecord<?, ?> record, Exception ex, int deliveryAttempt) {
                // Failed attempts are measured by Spring Kafka's listener timer.
            }

            @Override
            public void recovered(ConsumerRecord<?, ?> record, Exception ex) {
                deadLettered.get(record.topic()).increment();
            }
        };
    }
}
