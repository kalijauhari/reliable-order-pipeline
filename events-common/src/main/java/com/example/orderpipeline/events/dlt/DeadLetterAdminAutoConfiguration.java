package com.example.orderpipeline.events.dlt;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaTemplate;

@AutoConfiguration(after = KafkaAutoConfiguration.class)
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@ConditionalOnProperty(prefix = "pipeline.dlt-admin", name = "enabled", havingValue = "true", matchIfMissing = true)
public class DeadLetterAdminAutoConfiguration {

    @Bean
    public DeadLetterAdmin deadLetterAdmin(KafkaProperties kafkaProperties, KafkaTemplate<String, String> kafka) {
        return new DeadLetterAdmin(kafkaProperties, kafka);
    }

    @Bean
    public DeadLetterAdminController deadLetterAdminController(DeadLetterAdmin admin) {
        return new DeadLetterAdminController(admin);
    }
}
