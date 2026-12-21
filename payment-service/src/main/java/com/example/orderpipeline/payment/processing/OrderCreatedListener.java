package com.example.orderpipeline.payment.processing;

import com.example.orderpipeline.events.EventCodec;
import com.example.orderpipeline.events.OrderCreated;
import com.example.orderpipeline.events.Topics;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderCreatedListener {

    private final EventCodec codec;
    private final PaymentProcessingService processing;

    public OrderCreatedListener(EventCodec codec, PaymentProcessingService processing) {
        this.codec = codec;
        this.processing = processing;
    }

    // Exceptions are deliberately not caught: the container's error handler retries with backoff and
    // finally dead-letters the record (see ReliableMessagingAutoConfiguration).
    @KafkaListener(topics = Topics.ORDER_CREATED)
    public void onOrderCreated(String message) {
        processing.process(codec.deserialize(message, OrderCreated.class));
    }
}
