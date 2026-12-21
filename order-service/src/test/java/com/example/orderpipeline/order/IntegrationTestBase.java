package com.example.orderpipeline.order;

import com.example.orderpipeline.events.testing.PipelineContainers;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Real PostgreSQL and Kafka, shared by all integration tests.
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

    @DynamicPropertySource
    static void containerProperties(DynamicPropertyRegistry registry) {
        PipelineContainers.register(registry);
    }
}
