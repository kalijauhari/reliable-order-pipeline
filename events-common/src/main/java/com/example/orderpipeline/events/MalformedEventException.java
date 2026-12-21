package com.example.orderpipeline.events;

/** Thrown for messages that can never be processed, no matter how often they are retried. */
public class MalformedEventException extends RuntimeException {

    public MalformedEventException(String message, Throwable cause) {
        super(message, cause);
    }

    public MalformedEventException(String message) {
        super(message);
    }
}
