package com.payguard.fraud.alert;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import org.springframework.boot.json.JsonParserFactory;

/**
 * API view of an alert. {@code details} is returned as a JSON object, not as an escaped string.
 */
public record AlertResponse(
        UUID id,
        UUID sourceEventId,
        UUID transferId,
        UUID accountId,
        String ruleCode,
        String severity,
        String status,
        Map<String, Object> details,
        Instant occurredAt,
        Instant createdAt) {

    public static AlertResponse from(FraudAlert alert) {
        return new AlertResponse(
                alert.getId(), alert.getSourceEventId(), alert.getTransferId(), alert.getAccountId(),
                alert.getRuleCode().name(), alert.getSeverity().name(), alert.getStatus().name(),
                JsonParserFactory.getJsonParser().parseMap(alert.getDetails()),
                alert.getOccurredAt(), alert.getCreatedAt());
    }
}
