package com.example.orderpipeline.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.reset;

import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.testing.Timeouts;
import com.example.orderpipeline.events.testing.TopicReader;
import com.example.orderpipeline.events.outbox.OutboxEvent;
import com.example.orderpipeline.events.outbox.OutboxPublishException;
import com.example.orderpipeline.events.outbox.OutboxPublisher;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@TestPropertySource(properties = {"pipeline.outbox.send-timeout-ms=500", "pipeline.outbox.batch-size=2"})
class OutboxPublisherIT extends OutboxTestSupport {

    @Autowired
    private OutboxPublisher publisher;

    @Autowired
    private PlatformTransactionManager transactionManager;

    // Raw type: Boot registers its template as KafkaTemplate<?, ?>, which a parameterized spy cannot match.
    @SuppressWarnings("rawtypes")
    @MockitoSpyBean
    private KafkaTemplate kafka;

    @Test
    void publishesUnsentRowsMarksThemSentAndKeysByOrderId() {
        var event = seedOutboxRow();

        assertThat(publisher.publishBatch()).isEqualTo(1);

        assertThat(unsentCount()).isZero();
        var records = TopicReader.read(Topics.ORDER_CREATED,
                r -> r.value().contains(event.eventId().toString()), 1, Timeouts.EVENTUALLY);
        assertThat(records).hasSize(1);
        assertThat(records.get(0).key()).isEqualTo(event.payload().orderId().toString());
        assertThat(records.get(0).value()).contains(event.correlationId());
    }

    @Test
    void publishesAtMostTheConfiguredBatchSizePerCall() {
        seedOutboxRows(3);

        assertThat(publisher.publishBatch()).isEqualTo(2);

        assertThat(unsentCount()).isEqualTo(1);
    }

    @Test
    void sendFailureRollsBackTheWholeBatchSoNothingIsMarkedSent() {
        seedOutboxRows(2);
        // The first send really reaches Kafka, the second one fails.
        doCallRealMethod()
                .doReturn(CompletableFuture.failedFuture(new IllegalStateException("broker unavailable")))
                .when(kafka).send(anyString(), anyString(), anyString());

        assertThatThrownBy(publisher::publishBatch).isInstanceOf(OutboxPublishException.class);

        assertThat(unsentCount()).isEqualTo(2);
    }

    @Test
    void afterAFailureAllRowsAreRepublishedSoNothingIsLostAndTheFirstEventIsDuplicatedOnTheWire() {
        var events = seedOutboxRows(2);
        var first = events.get(0);
        var second = events.get(1);
        doCallRealMethod()
                .doReturn(CompletableFuture.failedFuture(new IllegalStateException("crash after first send")))
                .when(kafka).send(anyString(), anyString(), anyString());
        assertThatThrownBy(publisher::publishBatch).isInstanceOf(OutboxPublishException.class);
        reset(kafka);

        assertThat(publisher.publishBatch()).isEqualTo(2);

        assertThat(unsentCount()).isZero();
        // At-least-once: the first event was published twice. Consumers deduplicate on its eventId.
        assertThat(TopicReader.read(Topics.ORDER_CREATED,
                r -> r.value().contains(first.eventId().toString()), 2, Timeouts.EVENTUALLY)).hasSize(2);
        assertThat(TopicReader.read(Topics.ORDER_CREATED,
                r -> r.value().contains(second.eventId().toString()), 1, Timeouts.EVENTUALLY)).hasSize(1);
    }

    @Test
    void unacknowledgedSendTimesOutAndRollsBack() {
        seedOutboxRow();
        doReturn(new CompletableFuture<>()).when(kafka).send(anyString(), anyString(), anyString());

        long started = System.nanoTime();
        assertThatThrownBy(publisher::publishBatch).isInstanceOf(OutboxPublishException.class);

        assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)).isLessThan(5_000);
        assertThat(unsentCount()).isEqualTo(1);
    }

    @Test
    void concurrentClaimsGetDisjointRowsBecauseLockedRowsAreSkipped() {
        seedOutboxRows(5);

        var claims = new TransactionTemplate(transactionManager).execute(status -> {
            var first = outboxRepository.claimUnsent(3);
            // A second instance claims while the first still holds its row locks. Without SKIP LOCKED it
            // would block here until the first transaction ends.
            var second = CompletableFuture
                    .supplyAsync(() -> new TransactionTemplate(transactionManager)
                            .execute(s -> outboxRepository.claimUnsent(10)))
                    .orTimeout(5, TimeUnit.SECONDS)
                    .join();
            return List.of(first, second);
        });

        var firstIds = claims.get(0).stream().map(OutboxEvent::id).toList();
        var secondIds = claims.get(1).stream().map(OutboxEvent::id).toList();
        assertThat(firstIds).hasSize(3);
        assertThat(secondIds).hasSize(2).doesNotContainAnyElementsOf(firstIds);
    }
}
