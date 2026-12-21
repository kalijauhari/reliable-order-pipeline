package com.example.orderpipeline.events.kafka;

import com.example.orderpipeline.events.Correlation;
import com.example.orderpipeline.events.EventCodec;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.listener.RecordInterceptor;

/** Puts the event's correlationId into the logging context for the duration of record processing. */
public class CorrelationRecordInterceptor implements RecordInterceptor<Object, Object> {

    private final EventCodec codec;

    public CorrelationRecordInterceptor(EventCodec codec) {
        this.codec = codec;
    }

    @Override
    public ConsumerRecord<Object, Object> intercept(ConsumerRecord<Object, Object> record,
                                                    Consumer<Object, Object> consumer) {
        if (record.value() instanceof String json) {
            codec.correlationIdOf(json).ifPresent(Correlation::set);
        }
        return record;
    }

    @Override
    public void afterRecord(ConsumerRecord<Object, Object> record, Consumer<Object, Object> consumer) {
        Correlation.clear();
    }
}
