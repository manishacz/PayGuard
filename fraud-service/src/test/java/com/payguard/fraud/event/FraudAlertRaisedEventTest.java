package com.payguard.fraud.event;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.boot.json.JsonParserFactory;

class FraudAlertRaisedEventTest {

    @Test
    void serialisesToTheDocumentedContractAndRoundTripsThroughAJsonParser() {
        UUID alertId = UUID.randomUUID();
        UUID sourceEventId = UUID.randomUUID();
        UUID transferId = UUID.randomUUID();
        UUID accountId = UUID.randomUUID();
        FraudAlertRaisedEvent event = new FraudAlertRaisedEvent(alertId, sourceEventId, transferId, accountId,
                "VELOCITY", "MEDIUM", "{\"count\":6,\"windowSeconds\":60,\"threshold\":5}",
                Instant.parse("2026-11-28T09:15:30.123456Z"), Instant.parse("2026-11-28T09:15:30.480Z"));

        Map<String, Object> parsed = JsonParserFactory.getJsonParser().parseMap(event.toJson());

        assertThat(parsed.get("alertId")).isEqualTo(alertId.toString());
        assertThat(parsed.get("sourceEventId")).isEqualTo(sourceEventId.toString());
        assertThat(parsed.get("transferId")).isEqualTo(transferId.toString());
        assertThat(parsed.get("accountId")).isEqualTo(accountId.toString());
        assertThat(parsed.get("ruleCode")).isEqualTo("VELOCITY");
        assertThat(parsed.get("severity")).isEqualTo("MEDIUM");
        assertThat(parsed.get("occurredAt")).isEqualTo("2026-11-28T09:15:30.123456Z");
        assertThat(parsed.get("raisedAt")).isEqualTo("2026-11-28T09:15:30.480Z");
        assertThat(parsed.get("details")).isInstanceOf(Map.class);
        @SuppressWarnings("unchecked")
        Map<String, Object> details = (Map<String, Object>) parsed.get("details");
        assertThat(((Number) details.get("count")).longValue()).isEqualTo(6L);
        assertThat(((Number) details.get("threshold")).longValue()).isEqualTo(5L);
    }
}
