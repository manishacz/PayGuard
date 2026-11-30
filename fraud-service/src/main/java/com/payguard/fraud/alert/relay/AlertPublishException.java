package com.payguard.fraud.alert.relay;

/**
 * An alert could not be delivered to the broker (timeout, broker error, interruption).
 */
public class AlertPublishException extends RuntimeException {

    public AlertPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
