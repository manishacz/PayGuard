package com.payguard.fraud.event;

/**
 * A record can never be processed (bad JSON, missing field, missing eventId header). Retrying cannot help,
 * so the consumer dead-letters it immediately.
 */
public class MalformedEventException extends RuntimeException {

    public MalformedEventException(String message) {
        super(message);
    }

    public MalformedEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
