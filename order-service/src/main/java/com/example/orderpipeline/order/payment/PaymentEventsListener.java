package com.example.orderpipeline.order.payment;

import com.example.orderpipeline.events.EventCodec;
import com.example.orderpipeline.events.PaymentCompleted;
import com.example.orderpipeline.events.PaymentFailed;
import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.order.domain.OrderStatus;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PaymentEventsListener {

    private final EventCodec codec;
    private final OrderPaymentOutcomeService outcomes;

    public PaymentEventsListener(EventCodec codec, OrderPaymentOutcomeService outcomes) {
        this.codec = codec;
        this.outcomes = outcomes;
    }

    @KafkaListener(topics = Topics.PAYMENT_COMPLETED)
    public void onPaymentCompleted(String message) {
        var event = codec.deserialize(message, PaymentCompleted.class);
        outcomes.apply(event, event.payload().orderId(), OrderStatus.PAID);
    }

    @KafkaListener(topics = Topics.PAYMENT_FAILED)
    public void onPaymentFailed(String message) {
        var event = codec.deserialize(message, PaymentFailed.class);
        outcomes.apply(event, event.payload().orderId(), OrderStatus.PAYMENT_FAILED);
    }
}
