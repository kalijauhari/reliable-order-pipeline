package com.example.orderpipeline.order;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Real PostgreSQL and Kafka, started once per JVM and shared by all integration tests.
 *
 * <p>Defaults keep contexts quiet so cached contexts do not interfere: the outbox poller and Kafka
 * listeners are off unless a test turns them on, and retries are short so failure tests run quickly.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "pipeline.outbox.poller-enabled=false",
                "spring.kafka.listener.auto-startup=false",
                "pipeline.kafka.retry.max-retries=2",
                "pipeline.kafka.retry.initial-interval-ms=100",
                "pipeline.kafka.retry.max-interval-ms=200"
        })
public abstract class IntegrationTestBase {

    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.8.1");

    static {
        POSTGRES.start();
        KAFKA.start();
    }

    @DynamicPropertySource
    static void containerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }
}
