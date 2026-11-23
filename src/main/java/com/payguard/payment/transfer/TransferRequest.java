package com.payguard.payment.transfer;

import java.util.UUID;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;

/**
 * Body of {@code POST /api/v1/transfers}. {@code amount} is in minor currency units (paise/cents).
 */
public record TransferRequest(
        @NotNull UUID fromAccountId,
        @NotNull UUID toAccountId,
        @NotNull @Positive Long amount,
        @NotNull @Pattern(regexp = "^[A-Z]{3}$", message = "must be a 3-letter uppercase ISO-4217 code") String currency) {

    /**
     * Stable textual form used to fingerprint the request for idempotency.
     * Each field is fixed-format, so equal payloads always produce the same string.
     */
    public String canonical() {
        return fromAccountId + "|" + toAccountId + "|" + amount + "|" + currency;
    }
}
