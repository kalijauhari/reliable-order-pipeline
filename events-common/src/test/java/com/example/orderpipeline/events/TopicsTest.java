package com.example.orderpipeline.events;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class TopicsTest {

    @Test
    void deadLetterTopicNameAppendsSuffix() {
        assertThat(Topics.deadLetterOf(Topics.ORDER_CREATED)).isEqualTo("order.created.DLT");
    }
}
