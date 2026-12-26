package com.example.orderpipeline.events.dlt;

import java.time.Instant;

/**
 * A message that exhausted its retries. {@code deadLetterTopic}, {@code partition} and {@code offset}
 * identify it in the dead-letter topic; {@code key} and {@code value} are the original record, unchanged.
 */
public record DeadLetter(
        String deadLetterTopic,
        int partition,
        long offset,
        String originalTopic,
        String key,
        String value,
        String error,
        Instant deadLetteredAt) {
}
