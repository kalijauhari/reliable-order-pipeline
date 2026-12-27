package com.example.orderpipeline.events.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.BackOffExecution;
import org.springframework.util.backoff.FixedBackOff;

class ConsumerRetryMetricsTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final ConsumerRetryMetrics metrics = new ConsumerRetryMetrics(registry);

    private double retries() {
        return registry.get("pipeline.consumer.retries").counter().count();
    }

    @Test
    void buildingTheErrorHandlerIsNotCountedAsARetry() {
        new DefaultErrorHandler((record, ex) -> {}, metrics.countingRetriesOf(new FixedBackOff(0, 3)));

        assertThat(retries()).isZero();
    }

    @Test
    void eachWaitHandedOutForARecordCountsAsOneRetryAndGivingUpDoesNot() {
        var backOff = metrics.countingRetriesOf(new FixedBackOff(0, 2));
        backOff.start(); // the probe made when the error handler is built

        BackOffExecution execution = backOff.start();
        execution.nextBackOff();
        execution.nextBackOff();
        assertThat(retries()).isEqualTo(2);

        assertThat(execution.nextBackOff()).isEqualTo(BackOffExecution.STOP);
        assertThat(retries()).isEqualTo(2);
    }
}
