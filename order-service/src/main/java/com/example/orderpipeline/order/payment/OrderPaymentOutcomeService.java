package com.example.orderpipeline.order.payment;

import com.example.orderpipeline.events.EventEnvelope;
import com.example.orderpipeline.events.ProcessedMessages;
import com.example.orderpipeline.order.domain.OrderNotFoundException;
import com.example.orderpipeline.order.domain.OrderRepository;
import com.example.orderpipeline.order.domain.OrderStatus;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Idempotent consumer logic. The processed_messages insert and the status change share one DB
 * transaction, so they commit or roll back together:
 * <ul>
 *   <li>crash or exception before commit: neither is persisted, the redelivery is processed normally;</li>
 *   <li>crash after commit but before the Kafka offset commit: the redelivery finds the marker and is skipped.</li>
 * </ul>
 */
@Service
public class OrderPaymentOutcomeService {

    private static final Logger log = LoggerFactory.getLogger(OrderPaymentOutcomeService.class);

    private final ProcessedMessages processedMessages;
    private final OrderRepository orders;
    private final Counter duplicates;
    private final Counter rejectedTransitions;

    public OrderPaymentOutcomeService(ProcessedMessages processedMessages, OrderRepository orders,
                                      MeterRegistry meters) {
        this.processedMessages = processedMessages;
        this.orders = orders;
        this.duplicates = Counter.builder("orders.payment.events.duplicate").register(meters);
        this.rejectedTransitions = Counter.builder("orders.payment.events.rejected_transition").register(meters);
    }

    @Transactional
    public void apply(EventEnvelope<?> event, UUID orderId, OrderStatus target) {
        if (!processedMessages.markProcessed(event.eventId())) {
            duplicates.increment();
            log.info("Skipping already processed event {}", event.eventId());
            return;
        }

        // An unknown order throws: the transaction (including the marker) rolls back and the error
        // handler retries with backoff, then dead-letters.
        var order = orders.findByIdForUpdate(orderId).orElseThrow(() -> new OrderNotFoundException(orderId));

        if (!order.status().canTransitionTo(target)) {
            // Retrying cannot make this valid, so it is acknowledged (marker kept) instead of failing.
            rejectedTransitions.increment();
            log.warn("Ignoring event {}: order {} cannot move from {} to {}",
                    event.eventId(), orderId, order.status(), target);
            return;
        }

        orders.updateStatus(orderId, target);
        log.info("Order {} moved from {} to {}", orderId, order.status(), target);
    }
}
