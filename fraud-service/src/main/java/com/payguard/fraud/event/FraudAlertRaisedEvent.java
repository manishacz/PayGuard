package com.payguard.fraud.event;

import java.time.Instant;
import java.util.UUID;

/**
 * Producer-side view of {@code docs/contracts/fraud-alert-raised.v1.json}, built from a stored alert row.
 *
 * @param detailsJson rule-specific details, already valid JSON (built from numbers by the rules)
 * @param occurredAt  event time of the transfer that triggered the alert
 * @param raisedAt    when the alert row was created
 */
public record FraudAlertRaisedEvent(
        UUID alertId,
        UUID sourceEventId,
        UUID transferId,
        UUID accountId,
        String ruleCode,
        String severity,
        String detailsJson,
        Instant occurredAt,
        Instant raisedAt) {

    /**
     * Serialises to the contract JSON. Hand-built: every value is a UUID, an enum name, a timestamp, or JSON that
     * the rules constructed from numbers, so nothing needs escaping.
     */
    public String toJson() {
        return ("{\"alertId\":\"%s\",\"sourceEventId\":\"%s\",\"transferId\":\"%s\",\"accountId\":\"%s\","
                + "\"ruleCode\":\"%s\",\"severity\":\"%s\",\"details\":%s,"
                + "\"occurredAt\":\"%s\",\"raisedAt\":\"%s\"}")
                .formatted(alertId, sourceEventId, transferId, accountId, ruleCode, severity,
                        detailsJson, occurredAt, raisedAt);
    }
}
