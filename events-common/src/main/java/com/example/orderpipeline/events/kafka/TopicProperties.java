package com.example.orderpipeline.events.kafka;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Sizing of the pipeline topics. Defaults suit a single local broker. */
@ConfigurationProperties(prefix = "pipeline.kafka.topics")
public record TopicProperties(
        @DefaultValue("3") int partitions,
        @DefaultValue("1") short replicationFactor) {
}
