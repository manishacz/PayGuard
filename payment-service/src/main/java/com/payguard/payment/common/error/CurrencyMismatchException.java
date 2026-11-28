package com.payguard.payment.common.error;

/**
 * The request currency does not match both accounts. Maps to HTTP 422.
 */
public class CurrencyMismatchException extends PaymentException {

    public CurrencyMismatchException(String requested, String fromCurrency, String toCurrency) {
        super("CURRENCY_MISMATCH",
                "Request currency %s must match source (%s) and destination (%s) accounts"
                        .formatted(requested, fromCurrency, toCurrency));
    }
}
