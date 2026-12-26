package com.example.orderpipeline.events.dlt;

import com.example.orderpipeline.events.Topics;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;

/**
 * Reads the dead-letter topics and republishes a dead-lettered message to the topic it came from.
 *
 * <p>Dead-letter topics are shared by every service, so each service only sees the records its own consumer
 * group dead-lettered (recorded by Spring Kafka in a header). Replaying never deletes anything: Kafka cannot
 * remove a single message, so a record stays listed and can be replayed again. That is safe because the
 * consumers are idempotent. Replays go to the original topic, so other consumer groups see the message too
 * and ignore it as a duplicate.
 */
public class DeadLetterAdmin {

    private static final Set<String> DEAD_LETTER_TOPICS = Set.of(
            Topics.deadLetterOf(Topics.ORDER_CREATED),
            Topics.deadLetterOf(Topics.PAYMENT_COMPLETED),
            Topics.deadLetterOf(Topics.PAYMENT_FAILED));
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(500);
    private static final Duration SEND_TIMEOUT = Duration.ofSeconds(10);

    private final KafkaProperties kafkaProperties;
    private final KafkaTemplate<String, String> kafka;
    private final String consumerGroup;

    public DeadLetterAdmin(KafkaProperties kafkaProperties, KafkaTemplate<String, String> kafka) {
        this.kafkaProperties = kafkaProperties;
        this.kafka = kafka;
        this.consumerGroup = kafkaProperties.getConsumer().getGroupId();
    }

    /** The oldest dead letters of this service, at most {@code limit}. */
    public List<DeadLetter> list(int limit) {
        try (var consumer = newConsumer()) {
            var partitions = new ArrayList<TopicPartition>();
            for (var topic : DEAD_LETTER_TOPICS) {
                consumer.partitionsFor(topic).forEach(p -> partitions.add(new TopicPartition(topic, p.partition())));
            }
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            return readToEnd(consumer, partitions, limit, record -> true);
        }
    }

    /** Republishes the dead letter's original key and bytes to its original topic. */
    public Optional<DeadLetter> replay(String deadLetterTopic, int partition, long offset) {
        var deadLetter = find(deadLetterTopic, partition, offset);
        deadLetter.ifPresent(this::publish);
        return deadLetter;
    }

    private Optional<DeadLetter> find(String deadLetterTopic, int partition, long offset) {
        // Only the pipeline's own dead-letter topics: this endpoint must not become a general topic reader.
        if (!DEAD_LETTER_TOPICS.contains(deadLetterTopic)) {
            return Optional.empty();
        }
        var topicPartition = new TopicPartition(deadLetterTopic, partition);
        try (var consumer = newConsumer()) {
            consumer.assign(List.of(topicPartition));
            consumer.seek(topicPartition, offset);
            return readToEnd(consumer, List.of(topicPartition), 1, record -> record.offset() == offset)
                    .stream().findFirst();
        }
    }

    private void publish(DeadLetter deadLetter) {
        try {
            kafka.send(deadLetter.originalTopic(), deadLetter.key(), deadLetter.value())
                    .get(SEND_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while replaying to " + deadLetter.originalTopic(), e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Could not replay to " + deadLetter.originalTopic(), e);
        }
    }

    private List<DeadLetter> readToEnd(KafkaConsumer<String, String> consumer, List<TopicPartition> partitions,
                                       int limit, Predicate<ConsumerRecord<String, String>> accept) {
        var endOffsets = consumer.endOffsets(partitions);
        var result = new ArrayList<DeadLetter>();
        while (result.size() < limit
                && partitions.stream().anyMatch(p -> consumer.position(p) < endOffsets.get(p))) {
            for (var record : consumer.poll(POLL_TIMEOUT)) {
                if (result.size() < limit && accept.test(record)) {
                    toDeadLetter(record).ifPresent(result::add);
                }
            }
        }
        return result;
    }

    /** Empty for records another service dead-lettered, or that lack the headers needed to replay them. */
    private Optional<DeadLetter> toDeadLetter(ConsumerRecord<String, String> record) {
        var group = header(record, KafkaHeaders.DLT_ORIGINAL_CONSUMER_GROUP);
        var originalTopic = header(record, KafkaHeaders.DLT_ORIGINAL_TOPIC);
        if (!consumerGroup.equals(group) || originalTopic == null) {
            return Optional.empty();
        }
        return Optional.of(new DeadLetter(record.topic(), record.partition(), record.offset(), originalTopic,
                record.key(), record.value(), header(record, KafkaHeaders.DLT_EXCEPTION_MESSAGE),
                Instant.ofEpochMilli(record.timestamp())));
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private KafkaConsumer<String, String> newConsumer() {
        var properties = kafkaProperties.buildConsumerProperties(null);
        // Partitions are assigned by hand and nothing is committed, so this never joins or disturbs a group.
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "dlt-admin-" + UUID.randomUUID());
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return new KafkaConsumer<>(properties);
    }
}
