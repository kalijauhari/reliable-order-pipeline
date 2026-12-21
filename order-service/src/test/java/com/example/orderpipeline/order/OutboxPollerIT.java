package com.example.orderpipeline.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.testing.Timeouts;
import com.example.orderpipeline.events.testing.TopicReader;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

// The poller keeps running in a cached context and would steal rows seeded by other tests that share the
// database, so this context is closed as soon as the class finishes.
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {"pipeline.outbox.poller-enabled=true", "pipeline.outbox.poll-interval-ms=200"})
class OutboxPollerIT extends OutboxTestSupport {

    @Autowired
    private TestRestTemplate rest;

    @Test
    void orderCreatedViaTheApiIsPublishedToKafkaAndMarkedSentWithoutAnyManualStep() {
        var created = rest.postForEntity("/orders", Map.of("customerId", "customer-1", "amount", "5.00"),
                com.example.orderpipeline.order.web.OrderResponse.class).getBody();

        await().atMost(Timeouts.EVENTUALLY).untilAsserted(() -> assertThat(unsentCount()).isZero());

        var records = TopicReader.read(Topics.ORDER_CREATED,
                r -> created.id().toString().equals(r.key()), 1, Timeouts.EVENTUALLY);
        assertThat(records).hasSize(1);
    }
}
