package com.example.orderpipeline.events;

import java.util.UUID;
import org.slf4j.MDC;

public final class Correlation {

    public static final String MDC_KEY = "correlationId";

    private Correlation() {
    }

    public static String newId() {
        return UUID.randomUUID().toString();
    }

    /** The correlationId of the request or event being handled on this thread, or null if none. */
    public static String current() {
        return MDC.get(MDC_KEY);
    }

    public static void set(String correlationId) {
        MDC.put(MDC_KEY, correlationId);
    }

    public static void clear() {
        MDC.remove(MDC_KEY);
    }
}
