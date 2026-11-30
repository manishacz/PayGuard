package com.payguard.fraud.event;

import java.math.BigInteger;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import org.springframework.boot.json.JsonParserFactory;

/**
 * Consumer-side view of {@code docs/contracts/transfer-completed.v1.json}. Unknown fields are ignored, so the
 * producer can add fields without breaking this service. Amounts are minor currency units.
 */
public record TransferCompletedEvent(
        UUID transferId,
        UUID fromAccountId,
        UUID toAccountId,
        long amount,
        String currency,
        long fromBalanceAfter,
        long toBalanceAfter,
        Instant occurredAt) {

    /** The sender's balance before this transfer. */
    public long balanceBefore() {
        return Math.addExact(fromBalanceAfter, amount);
    }

    /**
     * Parses the record value.
     *
     * @throws MalformedEventException if the JSON is invalid or a required field is missing or has the wrong type
     */
    public static TransferCompletedEvent fromJson(String json) {
        if (json == null || json.isBlank()) {
            throw new MalformedEventException("Event payload is empty");
        }

        Map<String, Object> fields;
        try {
            fields = JsonParserFactory.getJsonParser().parseMap(json);
        } catch (RuntimeException e) {
            throw new MalformedEventException("Event payload is not a JSON object", e);
        }

        try {
            TransferCompletedEvent event = new TransferCompletedEvent(
                    uuid(fields, "transferId"),
                    uuid(fields, "fromAccountId"),
                    uuid(fields, "toAccountId"),
                    wholeNumber(fields, "amount"),
                    text(fields, "currency"),
                    wholeNumber(fields, "fromBalanceAfter"),
                    wholeNumber(fields, "toBalanceAfter"),
                    Instant.parse(text(fields, "occurredAt")));
            if (event.amount() <= 0) {
                throw new IllegalArgumentException("amount must be positive");
            }
            if (event.fromBalanceAfter() < 0 || event.toBalanceAfter() < 0) {
                throw new IllegalArgumentException("balances must not be negative");
            }
            return event;
        } catch (RuntimeException e) {
            throw new MalformedEventException("Invalid transfer event: " + e.getMessage(), e);
        }
    }

    private static UUID uuid(Map<String, Object> fields, String name) {
        return UUID.fromString(text(fields, name));
    }

    private static String text(Map<String, Object> fields, String name) {
        if (fields.get(name) instanceof String value && !value.isBlank()) {
            return value;
        }
        throw new IllegalArgumentException("field '" + name + "' is missing or not a string");
    }

    private static long wholeNumber(Map<String, Object> fields, String name) {
        Object value = fields.get(name);
        if (value instanceof Integer || value instanceof Long || value instanceof Short) {
            return ((Number) value).longValue();
        }
        if (value instanceof BigInteger big) {
            return big.longValueExact();
        }
        throw new IllegalArgumentException("field '" + name + "' is missing or not a whole number");
    }
}
