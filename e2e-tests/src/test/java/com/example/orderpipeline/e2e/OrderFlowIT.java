package com.example.orderpipeline.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** The system with nothing going wrong: the baseline the failure tests are compared against. */
class OrderFlowIT extends PipelineTestSupport {

    @Test
    void everyOrderIsPaidOrDeclinedAndNotifiedExactlyOnce() {
        var orderIds = createOrders(30);
        assertThat(orderIds).hasSize(30);

        awaitSettled(orderIds);

        assertExactlyOneEffectPerOrder(orderIds);
        assertNothingDeadLettered(orderIds);
    }

    @Test
    void correlationIdFollowsAnOrderThroughEveryService() {
        var correlationId = "e2e-corr-" + UUID.randomUUID();
        var orderId = createOrder(correlationId).orElseThrow();

        awaitSettled(List.of(orderId));

        assertThat(pipeline.paymentDb.queryForObject(
                "SELECT correlation_id FROM outbox_events WHERE aggregate_id = ?", String.class, orderId))
                .isEqualTo(correlationId);
        assertThat(pipeline.notificationDb.queryForObject(
                "SELECT correlation_id FROM notifications WHERE order_id = ?", String.class, orderId))
                .isEqualTo(correlationId);
    }
}
