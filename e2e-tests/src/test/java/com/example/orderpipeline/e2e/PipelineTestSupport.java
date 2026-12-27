package com.example.orderpipeline.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.testing.Timeouts;
import com.example.orderpipeline.events.testing.TopicReader;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

/** Shared steps of the end-to-end tests: drive the system over HTTP, then inspect each service's database. */
abstract class PipelineTestSupport {

    private static final ObjectMapper JSON = new ObjectMapper();

    protected final Pipeline pipeline = Pipeline.get();
    private final HttpClient http = HttpClient.newHttpClient();

    @BeforeEach
    void startAnyStoppedService() {
        pipeline.ensureAllRunning();
    }

    /** The order id if the service acknowledged the request; empty if it was unreachable or refused. */
    protected Optional<UUID> createOrder(String correlationId) {
        var request = HttpRequest.newBuilder(URI.create(pipeline.order.baseUrl() + "/orders"))
                .header("Content-Type", "application/json")
                .header("X-Correlation-Id", correlationId)
                .POST(HttpRequest.BodyPublishers.ofString("{\"customerId\":\"e2e\",\"amount\":19.99}"))
                .build();
        try {
            var response = http.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 201) {
                return Optional.empty();
            }
            return Optional.of(UUID.fromString(JSON.readTree(response.body()).get("id").asText()));
        } catch (IOException e) {
            return Optional.empty();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Optional.empty();
        }
    }

    /** Creates orders concurrently; returns the ids of those the service acknowledged. */
    protected List<UUID> createOrders(int count) {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var requests = IntStream.range(0, count)
                    .mapToObj(i -> CompletableFuture.supplyAsync(
                            () -> createOrder("e2e-" + UUID.randomUUID()), executor))
                    .toList();
            var acknowledged = new ArrayList<UUID>();
            requests.forEach(request -> request.join().ifPresent(acknowledged::add));
            return acknowledged;
        }
    }

    protected HttpResponse<String> get(String url) {
        return call(HttpRequest.newBuilder(URI.create(url)).GET().build());
    }

    protected HttpResponse<String> post(String url) {
        return call(HttpRequest.newBuilder(URI.create(url)).POST(HttpRequest.BodyPublishers.noBody()).build());
    }

    /** Current value of a Prometheus counter, e.g. {@code payments_events_duplicate_total}. */
    protected double counter(ServiceProcess service, String prometheusName, String... labelFragments) {
        return metric(service, prometheusName, labelFragments).orElse(0);
    }

    /**
     * Sum of the service's series with this name whose labels contain every fragment, for example
     * {@code result="success"}; empty if the service exposes no such series.
     */
    protected OptionalDouble metric(ServiceProcess service, String prometheusName, String... labelFragments) {
        var values = get(service.baseUrl() + "/actuator/prometheus").body().lines()
                .filter(line -> line.startsWith(prometheusName + "{") || line.startsWith(prometheusName + " "))
                .filter(line -> Arrays.stream(labelFragments).allMatch(line::contains))
                .mapToDouble(line -> Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1)))
                .toArray();
        return values.length == 0 ? OptionalDouble.empty() : OptionalDouble.of(Arrays.stream(values).sum());
    }

    private HttpResponse<String> call(HttpRequest request) {
        try {
            return http.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new IllegalStateException(request.method() + " " + request.uri() + " failed", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted: " + request.uri(), e);
        }
    }

    protected void awaitCount(JdbcTemplate db, String sql, long expected) {
        await().atMost(Timeouts.EVENTUALLY).until(() -> db.queryForObject(sql, Long.class) >= expected);
    }

    /** Waits until every order has been paid or declined, notified, and both outboxes are fully published. */
    protected void awaitSettled(List<UUID> orderIds) {
        await().atMost(Timeouts.EVENTUALLY).untilAsserted(() -> {
            assertThat(count(pipeline.orderDb, "SELECT count(*) FROM orders WHERE status <> 'CREATED' "
                    + "AND id IN (:ids)", orderIds)).isEqualTo(orderIds.size());
            assertThat(count(pipeline.notificationDb, "SELECT count(*) FROM notifications "
                    + "WHERE order_id IN (:ids)", orderIds)).isEqualTo(orderIds.size());
            assertThat(pipeline.orderDb.queryForObject(
                    "SELECT count(*) FROM outbox_events WHERE sent_at IS NULL", Long.class)).isZero();
            assertThat(pipeline.paymentDb.queryForObject(
                    "SELECT count(*) FROM outbox_events WHERE sent_at IS NULL", Long.class)).isZero();
        });
    }

    /**
     * Every order has exactly one payment and one notification, and all three services agree on the outcome.
     * A lost event shows up as a missing row; a duplicated side effect as an extra one.
     */
    protected void assertExactlyOneEffectPerOrder(List<UUID> orderIds) {
        var paymentStatus = outcomes(pipeline.paymentDb,
                "SELECT order_id, status FROM payments WHERE order_id IN (:ids)", orderIds);
        var orderStatus = outcomes(pipeline.orderDb,
                "SELECT id, status FROM orders WHERE id IN (:ids)", orderIds);
        var notificationType = outcomes(pipeline.notificationDb,
                "SELECT order_id, notification_type FROM notifications WHERE order_id IN (:ids)", orderIds);

        assertThat(paymentStatus.keySet()).containsExactlyInAnyOrderElementsOf(orderIds);
        assertThat(orderStatus.keySet()).containsExactlyInAnyOrderElementsOf(orderIds);
        assertThat(notificationType.keySet()).containsExactlyInAnyOrderElementsOf(orderIds);
        for (var orderId : orderIds) {
            var completed = paymentStatus.get(orderId).equals("COMPLETED");
            assertThat(orderStatus.get(orderId)).isEqualTo(completed ? "PAID" : "PAYMENT_FAILED");
            assertThat(notificationType.get(orderId)).isEqualTo(completed ? "PAYMENT_COMPLETED" : "PAYMENT_FAILED");
        }
    }

    protected void assertNothingDeadLettered(List<UUID> orderIds) {
        for (var topic : List.of(Topics.ORDER_CREATED, Topics.PAYMENT_COMPLETED, Topics.PAYMENT_FAILED)) {
            var deadLettered = TopicReader.read(Topics.deadLetterOf(topic),
                    record -> orderIds.stream().anyMatch(id -> record.value().contains(id.toString())),
                    1, Duration.ofSeconds(3));
            assertThat(deadLettered).as("dead-lettered records on %s.DLT", topic).isEmpty();
        }
    }

    protected long count(JdbcTemplate db, String sql, List<UUID> ids) {
        return new NamedParameterJdbcTemplate(db).queryForObject(sql, new MapSqlParameterSource("ids", ids),
                Long.class);
    }

    private Map<UUID, String> outcomes(JdbcTemplate db, String sql, List<UUID> ids) {
        var result = new HashMap<UUID, String>();
        new NamedParameterJdbcTemplate(db).query(sql, new MapSqlParameterSource("ids", ids), row -> {
            var previous = result.put(row.getObject(1, UUID.class), row.getString(2));
            // A second row for the same order is a duplicated side effect.
            assertThat(previous).as("duplicate row for order %s", row.getObject(1, UUID.class)).isNull();
        });
        return result;
    }
}
