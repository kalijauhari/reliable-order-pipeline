package com.example.orderpipeline.events.kafka;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Exponential backoff applied to consumer failures before a record is dead-lettered. */
@ConfigurationProperties(prefix = "pipeline.kafka.retry")
public record RetryProperties(
        @DefaultValue("4") int maxRetries,
        @DefaultValue("1000") long initialIntervalMs,
        @DefaultValue("2.0") double multiplier,
        @DefaultValue("30000") long maxIntervalMs) {
}
