package com.example.orderpipeline.events.outbox;

import com.example.orderpipeline.events.EventCodec;
import com.example.orderpipeline.events.kafka.ReliableMessagingAutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Outbox wiring. Opt-in per service ({@code pipeline.outbox.enabled=true}) because it needs an
 * {@code outbox_events} table in the service's own database.
 */
@AutoConfiguration(after = {KafkaAutoConfiguration.class, JdbcTemplateAutoConfiguration.class,
        ReliableMessagingAutoConfiguration.class})
@ConditionalOnProperty(name = "pipeline.outbox.enabled", havingValue = "true")
@EnableScheduling
@EnableConfigurationProperties(OutboxProperties.class)
public class OutboxAutoConfiguration {

    @Bean
    public OutboxRepository outboxRepository(JdbcTemplate jdbcTemplate) {
        return new OutboxRepository(jdbcTemplate);
    }

    @Bean
    public OutboxService outboxService(OutboxRepository repository, EventCodec codec) {
        return new OutboxService(repository, codec);
    }

    @Bean
    public OutboxMetrics outboxMetrics(OutboxRepository repository) {
        return new OutboxMetrics(repository);
    }

    @Bean
    public OutboxPublisher outboxPublisher(OutboxRepository repository, KafkaTemplate<String, String> kafka,
                                           OutboxProperties properties) {
        return new OutboxPublisher(repository, kafka, properties);
    }

    /** The poller can be switched off so tests can drive {@link OutboxPublisher#publishBatch()} by hand. */
    @Bean
    @ConditionalOnProperty(name = "pipeline.outbox.poller-enabled", havingValue = "true", matchIfMissing = true)
    public OutboxPoller outboxPoller(OutboxPublisher publisher, OutboxProperties properties) {
        return new OutboxPoller(publisher, properties);
    }
}
