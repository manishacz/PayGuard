package com.payguard.payment.common.error;

/**
 * Structurally invalid request (for example a missing Idempotency-Key header). Maps to HTTP 400.
 */
public class InvalidRequestException extends PaymentException {

    public InvalidRequestException(String message) {
        super("INVALID_REQUEST", message);
    }
}
