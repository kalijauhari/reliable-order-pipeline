package com.example.orderpipeline.events.kafka;

import com.example.orderpipeline.events.EventCodec;
import com.example.orderpipeline.events.MalformedEventException;
import com.example.orderpipeline.events.ProcessedMessages;
import com.example.orderpipeline.events.Topics;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * Shared consumer reliability wiring. Spring Boot attaches the {@link CommonErrorHandler} and
 * {@link RecordInterceptor} beans below to every {@code @KafkaListener} container.
 */
@AutoConfiguration(after = {KafkaAutoConfiguration.class, JdbcTemplateAutoConfiguration.class})
@EnableConfigurationProperties({RetryProperties.class, TopicProperties.class})
public class ReliableMessagingAutoConfiguration {

    /**
     * Declares every pipeline topic and its dead-letter topic. Each service declares the full set, which
     * is idempotent, so startup order between services does not matter and consumers never subscribe to
     * a topic that does not exist yet.
     */
    @Bean
    public KafkaAdmin.NewTopics pipelineTopics(TopicProperties topics) {
        var main = Stream.of(Topics.ORDER_CREATED, Topics.PAYMENT_COMPLETED, Topics.PAYMENT_FAILED);
        return new KafkaAdmin.NewTopics(main
                .flatMap(name -> Stream.of(
                        TopicBuilder.name(name)
                                .partitions(topics.partitions()).replicas(topics.replicationFactor()).build(),
                        TopicBuilder.name(Topics.deadLetterOf(name))
                                .partitions(1).replicas(topics.replicationFactor()).build()))
                .toArray(NewTopic[]::new));
    }

    @Bean
    @ConditionalOnMissingBean
    public EventCodec eventCodec() {
        return new EventCodec();
    }

    @Bean
    @ConditionalOnMissingBean
    public ProcessedMessages processedMessages(JdbcTemplate jdbcTemplate) {
        return new ProcessedMessages(jdbcTemplate);
    }

    @Bean
    public RecordInterceptor<Object, Object> correlationRecordInterceptor(EventCodec codec) {
        return new CorrelationRecordInterceptor(codec);
    }

    /**
     * Retries a failing record with exponential backoff: the consumer thread waits, then re-fetches the
     * same record, so later records of the partition are not processed first and per-order ordering is
     * kept. When retries are exhausted the original record is published to "<topic>.DLT" and its offset
     * is committed, so one poison message cannot block the partition forever.
     */
    @Bean
    @ConditionalOnMissingBean
    public CommonErrorHandler kafkaErrorHandler(KafkaOperations<?, ?> kafkaOperations,
                                                RetryProperties retry, MeterRegistry meters) {
        // Partition -1 lets the producer choose, so the DLT does not need the same partition count.
        var recoverer = new DeadLetterPublishingRecoverer(kafkaOperations,
                (record, ex) -> new TopicPartition(Topics.deadLetterOf(record.topic()), -1));

        var backOff = new ExponentialBackOff(retry.initialIntervalMs(), retry.multiplier());
        backOff.setMaxInterval(retry.maxIntervalMs());
        backOff.setMaxAttempts(retry.maxRetries());

        var metrics = new ConsumerRetryMetrics(meters);
        var handler = new DefaultErrorHandler(recoverer, metrics.countingRetriesOf(backOff));
        handler.setRetryListeners(metrics.countingDeadLetters());
        // Retrying cannot fix a message that is not parseable; dead-letter it immediately.
        handler.addNotRetryableExceptions(MalformedEventException.class);
        return handler;
    }
}
