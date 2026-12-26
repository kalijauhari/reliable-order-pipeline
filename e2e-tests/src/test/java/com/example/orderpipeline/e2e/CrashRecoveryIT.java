package com.example.orderpipeline.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Failure injection: each service in turn is killed with SIGKILL while orders are flowing through the
 * system, then restarted. Afterwards every order the system acknowledged must have been processed exactly
 * once, which is what at-least-once delivery plus idempotent consumers is supposed to guarantee.
 */
class CrashRecoveryIT extends PipelineTestSupport {

    private enum Victim {
        ORDER_SERVICE(p -> p.order, p -> p.orderDb, "SELECT count(*) FROM orders",
                "SELECT count(*) FROM orders WHERE status <> 'CREATED' AND id IN (:ids)"),
        PAYMENT_SERVICE(p -> p.payment, p -> p.paymentDb, "SELECT count(*) FROM payments",
                "SELECT count(*) FROM payments WHERE order_id IN (:ids)"),
        NOTIFICATION_SERVICE(p -> p.notification, p -> p.notificationDb, "SELECT count(*) FROM notifications",
                "SELECT count(*) FROM notifications WHERE order_id IN (:ids)");

        private final Function<Pipeline, ServiceProcess> process;
        private final Function<Pipeline, JdbcTemplate> database;
        /** Counts the rows the victim writes as it works, to tell when it is in the middle of the burst. */
        private final String progressQuery;
        /** Counts the given orders the victim has finished its part for. */
        private final String completedQuery;

        Victim(Function<Pipeline, ServiceProcess> process, Function<Pipeline, JdbcTemplate> database,
               String progressQuery, String completedQuery) {
            this.process = process;
            this.database = database;
            this.progressQuery = progressQuery;
            this.completedQuery = completedQuery;
        }
    }

    @ParameterizedTest
    @EnumSource(Victim.class)
    void noOrderIsLostOrProcessedTwiceWhenAServiceIsKilledMidFlow(Victim victim) {
        var service = victim.process.apply(pipeline);
        var database = victim.database.apply(pipeline);
        var rowsBefore = database.queryForObject(victim.progressQuery, Long.class);

        var burst = CompletableFuture.supplyAsync(() -> createOrders(100));
        awaitCount(database, victim.progressQuery, rowsBefore + 3);
        service.kill();

        // Requests that were in flight when the order service died fail and are not counted: only orders the
        // system acknowledged are promised to survive.
        var acknowledged = new ArrayList<>(burst.join());
        // While payment or notification is down the order service keeps accepting orders; their events wait
        // in Kafka. (With the order service down this returns nothing.)
        acknowledged.addAll(createOrders(10));
        assertThat(acknowledged).isNotEmpty();
        // The kill must have left work outstanding, otherwise the test proves nothing about recovery.
        assertThat(count(database, victim.completedQuery, acknowledged)).isLessThan(acknowledged.size());

        service.start();
        acknowledged.addAll(createOrders(10));

        awaitSettled(acknowledged);
        assertExactlyOneEffectPerOrder(acknowledged);
        assertNothingDeadLettered(acknowledged);
    }
}
