package com.payguard.payment.common.error;

/**
 * Base class for expected business failures. Carries a stable machine-readable code
 * that is returned to clients and stored on FAILED idempotency records.
 */
public abstract class PaymentException extends RuntimeException {

    private final String code;

    protected PaymentException(String code, String message) {
        super(message);
        this.code = code;
    }

    public String getCode() {
        return code;
    }
}
