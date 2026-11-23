package com.payguard.payment.common.error;

/**
 * The Idempotency-Key cannot be used for this request. Maps to HTTP 409.
 */
public class IdempotencyConflictException extends PaymentException {

    private IdempotencyConflictException(String code, String message) {
        super(code, message);
    }

    /** The same key was already used with a different request body. */
    public static IdempotencyConflictException keyReuse(String key) {
        return new IdempotencyConflictException("IDEMPOTENCY_KEY_REUSED",
                "Idempotency-Key '" + key + "' was already used with a different request payload");
    }

    /** A request with the same key is still being processed. */
    public static IdempotencyConflictException requestInFlight(String key) {
        return new IdempotencyConflictException("REQUEST_IN_PROGRESS",
                "A request with Idempotency-Key '" + key + "' is already in progress");
    }
}
