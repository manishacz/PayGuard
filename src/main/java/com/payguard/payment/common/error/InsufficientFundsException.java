package com.payguard.payment.common.error;

import java.util.UUID;

/**
 * The source account balance is lower than the requested amount. Maps to HTTP 422.
 */
public class InsufficientFundsException extends PaymentException {

    public InsufficientFundsException(UUID accountId, long balance, long requested) {
        super("INSUFFICIENT_FUNDS",
                "Account %s has balance %d but %d was requested".formatted(accountId, balance, requested));
    }
}
