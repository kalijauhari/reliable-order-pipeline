package com.example.orderpipeline.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.orderpipeline.events.OrderCreated;
import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.order.domain.OrderService;
import com.example.orderpipeline.order.web.OrderResponse;
import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;

class OrderCreationIT extends OutboxTestSupport {

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private OrderService orderService;

    @Test
    void postOrderStoresOrderAndOutboxEventWithTheCallersCorrelationId() {
        var headers = new HttpHeaders();
        headers.set("X-Correlation-Id", "corr-from-client");
        var body = Map.of("customerId", "customer-1", "amount", "42.50");

        var response = rest.postForEntity("/orders", new HttpEntity<>(body, headers), OrderResponse.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getHeaders().getFirst("X-Correlation-Id")).isEqualTo("corr-from-client");
        var order = response.getBody();
        assertThat(order.status()).isEqualTo("CREATED");

        var outboxRow = jdbc.queryForMap("SELECT * FROM outbox_events WHERE aggregate_id = ?", order.id());
        assertThat(outboxRow.get("topic")).isEqualTo(Topics.ORDER_CREATED);
        assertThat(outboxRow.get("correlation_id")).isEqualTo("corr-from-client");
        assertThat(outboxRow.get("sent_at")).isNull();
        var event = codec.deserialize((String) outboxRow.get("payload"), OrderCreated.class);
        assertThat(event.payload().orderId()).isEqualTo(order.id());
        assertThat(event.correlationId()).isEqualTo("corr-from-client");
        assertThat(event.schemaVersion()).isEqualTo(1);
    }

    @Test
    void correlationIdIsGeneratedWhenTheCallerSendsNone() {
        var response = rest.postForEntity("/orders",
                Map.of("customerId", "customer-1", "amount", "10.00"), OrderResponse.class);

        assertThat(response.getHeaders().getFirst("X-Correlation-Id")).isNotBlank();
    }

    @Test
    void invalidRequestIsRejectedAndNothingIsStored() {
        var response = rest.postForEntity("/orders", Map.of("customerId", "", "amount", "-1"), String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM orders", Long.class)).isZero();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox_events", Long.class)).isZero();
    }

    @Test
    void ifTheOutboxInsertFailsTheOrderInsertIsRolledBackToo() {
        // A real database failure: NOT VALID skips checking existing rows but still rejects every new insert.
        jdbc.execute("ALTER TABLE outbox_events ADD CONSTRAINT reject_all CHECK (false) NOT VALID");
        try {
            assertThatThrownBy(() -> orderService.create("customer-1", BigDecimal.TEN, "corr"))
                    .isInstanceOf(DataAccessException.class);
        } finally {
            jdbc.execute("ALTER TABLE outbox_events DROP CONSTRAINT reject_all");
        }

        assertThat(jdbc.queryForObject("SELECT count(*) FROM orders", Long.class)).isZero();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox_events", Long.class)).isZero();
    }

    @Test
    void unknownOrderReturnsNotFound() {
        var response = rest.getForEntity("/orders/" + UUID.randomUUID(), String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }
}
