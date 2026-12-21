package com.example.orderpipeline.events.testing;

import java.time.Duration;

public final class Timeouts {

    /**
     * Upper bound for anything that must eventually happen (a Kafka round trip, a retry cycle). Awaits
     * return as soon as the condition holds, so a large value costs nothing when things work; it only
     * absorbs slow CI runners.
     */
    public static final Duration EVENTUALLY = Duration.ofSeconds(60);

    private Timeouts() {
    }
}
