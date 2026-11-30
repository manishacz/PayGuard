package com.payguard.fraud.support;

import java.time.Instant;
import java.util.UUID;

import com.payguard.fraud.rules.FraudRulesProperties;

/**
 * Builders for test events and rule settings.
 */
public final class TestEvents {

    /** Fixed event-time origin; tests never depend on the wall clock for event time. */
    public static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    private TestEvents() {
    }

    /** JSON exactly as payment-service writes it (see docs/contracts/transfer-completed.v1.json). */
    public static String transferJson(UUID transferId, UUID from, UUID to, long amount, long fromBalanceAfter,
                                      Instant occurredAt) {
        return ("{\"transferId\":\"%s\",\"fromAccountId\":\"%s\",\"toAccountId\":\"%s\","
                + "\"amount\":%d,\"currency\":\"INR\",\"fromBalanceAfter\":%d,\"toBalanceAfter\":%d,"
                + "\"occurredAt\":\"%s\"}")
                .formatted(transferId, from, to, amount, fromBalanceAfter, amount, occurredAt);
    }

    /** The documented defaults: 5 per 60 s, 80 %, three in-band amounts per 24 h below 1,000,000. */
    public static FraudRulesProperties defaultRules() {
        return new FraudRulesProperties(
                new FraudRulesProperties.Velocity(60, 5, 60),
                new FraudRulesProperties.RapidDrain(80, 10_000L, 300),
                new FraudRulesProperties.Structuring(1_000_000L, 10, 3, 24, 3600));
    }
}
