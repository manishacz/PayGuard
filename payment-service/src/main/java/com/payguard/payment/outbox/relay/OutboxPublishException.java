package com.payguard.payment.outbox.relay;

/**
 * An outbox event could not be delivered to the broker (timeout, broker error, interruption).
 */
public class OutboxPublishException extends RuntimeException {

    public OutboxPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
