package com.payguard.payment.transfer;

import java.util.Map;
import java.util.UUID;

import org.springframework.boot.json.JsonParserFactory;

/**
 * Result of a posted transfer. Also the payload cached for idempotent replays.
 */
public record TransferResponse(UUID transferId, String status, long fromBalanceAfter, long toBalanceAfter) {

    public static final String COMPLETED = "COMPLETED";

    /**
     * Serializes to the JSON stored in {@code idempotency_records.response_payload}. Hand-built because every
     * value is a UUID, a fixed status word, or a number, so nothing needs escaping.
     */
    public String toJson() {
        return "{\"transferId\":\"%s\",\"status\":\"%s\",\"fromBalanceAfter\":%d,\"toBalanceAfter\":%d}"
                .formatted(transferId, status, fromBalanceAfter, toBalanceAfter);
    }

    /** Rebuilds a response from the JSON written by {@link #toJson()}. */
    public static TransferResponse fromJson(String json) {
        Map<String, Object> fields = JsonParserFactory.getJsonParser().parseMap(json);
        return new TransferResponse(
                UUID.fromString((String) fields.get("transferId")),
                (String) fields.get("status"),
                ((Number) fields.get("fromBalanceAfter")).longValue(),
                ((Number) fields.get("toBalanceAfter")).longValue());
    }
}
