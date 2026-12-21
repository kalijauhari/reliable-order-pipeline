package com.example.orderpipeline.payment.processing;

import com.example.orderpipeline.events.EventEnvelope;
import com.example.orderpipeline.events.OrderCreated;
import com.example.orderpipeline.events.PaymentCompleted;
import com.example.orderpipeline.events.PaymentFailed;
import com.example.orderpipeline.events.ProcessedMessages;
import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.outbox.OutboxService;
import com.example.orderpipeline.payment.domain.Payment;
import com.example.orderpipeline.payment.domain.PaymentRepository;
import com.example.orderpipeline.payment.domain.PaymentStatus;
import com.example.orderpipeline.payment.simulation.PaymentSimulator;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Idempotent consumer with a transactional outbox, in one DB transaction:
 * <ol>
 *   <li>processed_messages marker: guards against the same <em>event</em> being delivered twice;</li>
 *   <li>payment row, UNIQUE(order_id): guards against the same <em>order</em> being paid twice even when
 *       it arrives in a different event;</li>
 *   <li>outbox row for payment.completed / payment.failed: the result event is published iff the payment
 *       is stored.</li>
 * </ol>
 * Any exception rolls back all three, so a redelivered record starts from a clean slate.
 */
@Service
public class PaymentProcessingService {

    private static final Logger log = LoggerFactory.getLogger(PaymentProcessingService.class);

    private final ProcessedMessages processedMessages;
    private final PaymentRepository payments;
    private final OutboxService outbox;
    private final PaymentSimulator simulator;
    private final Counter duplicateEvents;
    private final Counter duplicateOrders;

    public PaymentProcessingService(ProcessedMessages processedMessages, PaymentRepository payments,
                                    OutboxService outbox, PaymentSimulator simulator, MeterRegistry meters) {
        this.processedMessages = processedMessages;
        this.payments = payments;
        this.outbox = outbox;
        this.simulator = simulator;
        this.duplicateEvents = Counter.builder("payments.events.duplicate").register(meters);
        this.duplicateOrders = Counter.builder("payments.orders.duplicate").register(meters);
    }

    @Transactional
    public void process(EventEnvelope<OrderCreated> event) {
        if (!processedMessages.markProcessed(event.eventId())) {
            duplicateEvents.increment();
            log.info("Skipping already processed event {}", event.eventId());
            return;
        }

        var order = event.payload();
        boolean approved = simulator.approves();
        var payment = new Payment(UUID.randomUUID(), order.orderId(), order.customerId(), order.amount(),
                approved ? PaymentStatus.COMPLETED : PaymentStatus.FAILED,
                approved ? null : PaymentSimulator.DECLINE_REASON);

        if (!payments.insertIfAbsent(payment)) {
            // Skipped, not thrown: retrying would hit the same row, and the marker stays so this
            // event is not looked at again.
            duplicateOrders.increment();
            log.warn("Order {} already has a payment; skipping event {}", order.orderId(), event.eventId());
            return;
        }

        if (approved) {
            outbox.append(Topics.PAYMENT_COMPLETED, order.orderId(), event.correlationId(),
                    new PaymentCompleted(order.orderId()));
        } else {
            outbox.append(Topics.PAYMENT_FAILED, order.orderId(), event.correlationId(),
                    new PaymentFailed(order.orderId(), payment.failureReason()));
        }
        log.info("Payment for order {} {}", order.orderId(), payment.status());
    }
}
