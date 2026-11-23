package com.payguard.payment.common.error;

import java.util.UUID;

/**
 * A referenced account does not exist. Maps to HTTP 404.
 */
public class AccountNotFoundException extends PaymentException {

    public AccountNotFoundException(UUID accountId) {
        super("ACCOUNT_NOT_FOUND", "Account not found: " + accountId);
    }
}
