package com.example.orderpipeline.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.when;

import com.example.orderpipeline.events.Topics;
import com.example.orderpipeline.events.dlt.DeadLetter;
import com.example.orderpipeline.events.testing.Timeouts;
import com.example.orderpipeline.events.testing.TopicReader;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

class DeadLetterAdminIT extends PaymentTestSupport {

    private static final String DEAD_LETTER_TOPIC = Topics.deadLetterOf(Topics.ORDER_CREATED);

    @Autowired
    private TestRestTemplate rest;

    @BeforeEach
    void approvePayments() {
        when(simulator.approves()).thenReturn(true);
    }

    @AfterEach
    void restoreOutboxTable() {
        allowOutboxInserts();
    }

    @Test
    void listsADeadLetterWithItsOriginalKeyBytesAndError() {
        rejectOutboxInserts();
        var event = newOrderEvent();
        send(event);

        var deadLetter = awaitDeadLetterFor(event.eventId());

        assertThat(deadLetter.originalTopic()).isEqualTo(Topics.ORDER_CREATED);
        assertThat(deadLetter.key()).isEqualTo(event.payload().orderId().toString());
        assertThat(deadLetter.value()).isEqualTo(codec.serialize(event));
        assertThat(deadLetter.error()).isNotBlank();
    }

    @Test
    void replayAfterTheCauseIsFixedProcessesTheOrder_andReplayingAgainIsSkippedAsDuplicate() {
        rejectOutboxInserts();
        var event = newOrderEvent();
        var orderId = event.payload().orderId();
        send(event);
        var deadLetter = awaitDeadLetterFor(event.eventId());
        assertThat(paymentCount(orderId)).isZero();

        allowOutboxInserts();
        assertThat(replay(deadLetter).getStatusCode()).isEqualTo(HttpStatus.OK);

        awaitPaymentFor(orderId);
        // The replay is the original key and bytes, back on the original topic.
        var copies = TopicReader.read(Topics.ORDER_CREATED, r -> codec.serialize(event).equals(r.value()), 2,
                Timeouts.EVENTUALLY);
        assertThat(copies).hasSize(2).allSatisfy(r -> assertThat(r.key()).isEqualTo(orderId.toString()));

        // Kafka cannot delete the dead letter, so it is still listed and can be replayed again.
        var duplicatesBefore = counter("payments.events.duplicate");
        assertThat(replay(awaitDeadLetterFor(event.eventId())).getStatusCode()).isEqualTo(HttpStatus.OK);
        awaitCounterAtLeast("payments.events.duplicate", duplicatesBefore + 1);
        assertThat(paymentCount(orderId)).isEqualTo(1);
        assertThat(processedCount(event.eventId())).isEqualTo(1);
    }

    @Test
    void ignoresRecordsThatThisServiceDidNotDeadLetter_andRefusesToReplayOthers() throws Exception {
        // In the dead-letter topic but without the headers the dead-letter publisher writes.
        var key = UUID.randomUUID().toString();
        var metadata = kafka.send(DEAD_LETTER_TOPIC, key, "foreign").get().getRecordMetadata();

        assertThat(listDeadLetters()).noneMatch(letter -> key.equals(letter.key()));
        assertThat(replay(DEAD_LETTER_TOPIC, metadata.partition(), metadata.offset()).getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(replay(DEAD_LETTER_TOPIC, metadata.partition(), metadata.offset() + 1000).getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);
        // Only the pipeline's dead-letter topics can be read through this endpoint.
        assertThat(replay(Topics.ORDER_CREATED, 0, 0).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    private DeadLetter awaitDeadLetterFor(UUID eventId) {
        await().atMost(Timeouts.EVENTUALLY).until(() -> deadLettersFor(eventId).size() == 1);
        return deadLettersFor(eventId).get(0);
    }

    private List<DeadLetter> deadLettersFor(UUID eventId) {
        return listDeadLetters().stream().filter(letter -> letter.value().contains(eventId.toString())).toList();
    }

    private List<DeadLetter> listDeadLetters() {
        return Arrays.asList(rest.getForObject("/admin/dlt?limit=1000", DeadLetter[].class));
    }

    private ResponseEntity<DeadLetter> replay(DeadLetter deadLetter) {
        return replay(deadLetter.deadLetterTopic(), deadLetter.partition(), deadLetter.offset());
    }

    private ResponseEntity<DeadLetter> replay(String topic, int partition, long offset) {
        return rest.postForEntity("/admin/dlt/replay?topic={t}&partition={p}&offset={o}", null, DeadLetter.class,
                topic, partition, offset);
    }
}
