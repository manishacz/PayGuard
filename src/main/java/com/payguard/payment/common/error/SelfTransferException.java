package com.payguard.payment.common.error;

import java.util.UUID;

/**
 * Source and destination are the same account. Maps to HTTP 422.
 */
public class SelfTransferException extends PaymentException {

    public SelfTransferException(UUID accountId) {
        super("SELF_TRANSFER", "Cannot transfer from and to the same account: " + accountId);
    }
}
