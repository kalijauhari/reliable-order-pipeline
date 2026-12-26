package com.example.orderpipeline.e2e;

import static org.awaitility.Awaitility.await;

import com.example.orderpipeline.events.testing.PipelineContainers;
import com.example.orderpipeline.events.testing.Timeouts;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;

/** Talks to the broker the way a misbehaving neighbour would: raw writes, and lag checks. */
final class KafkaTestClient {

    private KafkaTestClient() {
    }

    /** Writes one record and waits for the broker's acknowledgement. {@code partition} null lets the key choose. */
    static void send(String topic, Integer partition, String key, String value) {
        try (var producer = new KafkaProducer<String, String>(Map.<String, Object>of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, PipelineContainers.KAFKA.getBootstrapServers(),
                ProducerConfig.ACKS_CONFIG, "all",
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))) {
            producer.send(new ProducerRecord<>(topic, partition, key, value)).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while sending to " + topic, e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Cannot send to " + topic, e);
        }
    }

    /**
     * Waits until {@code group} has committed everything currently in {@code topic}. Used after injecting
     * records, so a test knows they were consumed before asserting that they changed nothing.
     */
    static void awaitGroupCaughtUp(String group, String topic) {
        try (var admin = Admin.create(Map.<String, Object>of(
                "bootstrap.servers", PipelineContainers.KAFKA.getBootstrapServers()))) {
            await().atMost(Timeouts.EVENTUALLY).ignoreExceptions().until(() -> lag(admin, group, topic) == 0);
        }
    }

    private static long lag(Admin admin, String group, String topic) throws Exception {
        var partitions = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic)
                .partitions().stream().map(p -> new TopicPartition(topic, p.partition())).toList();
        var latest = new HashMap<TopicPartition, OffsetSpec>();
        partitions.forEach(partition -> latest.put(partition, OffsetSpec.latest()));
        var endOffsets = admin.listOffsets(latest).all().get();
        var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
        long lag = 0;
        for (var partition : partitions) {
            var offset = committed.get(partition);
            lag += endOffsets.get(partition).offset() - (offset == null ? 0 : offset.offset());
        }
        return lag;
    }
}
