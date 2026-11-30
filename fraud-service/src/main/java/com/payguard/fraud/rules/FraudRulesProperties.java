package com.payguard.fraud.rules;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Rule thresholds under {@code payguard.fraud}. All money values are minor currency units.
 */
@ConfigurationProperties(prefix = "payguard.fraud")
public record FraudRulesProperties(
        @DefaultValue Velocity velocity,
        @DefaultValue RapidDrain rapidDrain,
        @DefaultValue Structuring structuring) {

    /** More than {@code maxTransfers} transfers from one account inside {@code windowSeconds}. */
    public record Velocity(
            @DefaultValue("60") int windowSeconds,
            @DefaultValue("5") int maxTransfers,
            @DefaultValue("60") int cooldownSeconds) {
    }

    /** A single transfer of at least {@code percent} of the sender's balance (ignored below {@code minBalanceBefore}). */
    public record RapidDrain(
            @DefaultValue("80") int percent,
            @DefaultValue("10000") long minBalanceBefore,
            @DefaultValue("300") int cooldownSeconds) {
    }

    /**
     * At least {@code minOccurrences} transfers inside {@code windowHours} whose amount is within
     * {@code bandPercent} below {@code reportingThreshold}. The threshold is an illustrative placeholder.
     */
    public record Structuring(
            @DefaultValue("1000000") long reportingThreshold,
            @DefaultValue("10") int bandPercent,
            @DefaultValue("3") int minOccurrences,
            @DefaultValue("24") int windowHours,
            @DefaultValue("3600") int cooldownSeconds) {
    }
}
