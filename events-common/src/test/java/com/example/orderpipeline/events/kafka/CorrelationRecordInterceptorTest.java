package com.example.orderpipeline.events.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.orderpipeline.events.Correlation;
import com.example.orderpipeline.events.EventCodec;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class CorrelationRecordInterceptorTest {

    private final CorrelationRecordInterceptor interceptor = new CorrelationRecordInterceptor(new EventCodec());

    @AfterEach
    void cleanUp() {
        Correlation.clear();
    }

    @Test
    void correlationIdIsInLoggingContextWhileRecordIsProcessedAndRemovedAfterwards() {
        var record = new ConsumerRecord<Object, Object>("t", 0, 0L, "k", "{\"correlationId\":\"corr-42\"}");

        interceptor.intercept(record, null);
        assertThat(Correlation.current()).isEqualTo("corr-42");

        interceptor.afterRecord(record, null);
        assertThat(Correlation.current()).isNull();
    }

    @Test
    void recordWithoutParsableCorrelationIdLeavesContextEmpty() {
        var record = new ConsumerRecord<Object, Object>("t", 0, 0L, "k", "garbage");

        interceptor.intercept(record, null);

        assertThat(Correlation.current()).isNull();
    }
}
