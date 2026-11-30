package com.payguard.fraud.rules;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import com.payguard.fraud.event.TransferCompletedEvent;
import com.payguard.fraud.support.TestEvents;

import org.junit.jupiter.api.Test;

class RapidDrainRuleTest {

    private final RapidDrainRule rule = new RapidDrainRule(TestEvents.defaultRules());

    @Test
    void flagsATransferOfExactlyEightyPercentOfThePriorBalance() {
        // balance before = 2,000 + 8,000 = 10,000; 8,000 is exactly 80 %
        Optional<RuleResult> result = rule.evaluate(UUID.randomUUID(), event(8_000, 2_000));

        assertThat(result).isPresent();
        assertThat(result.get().code()).isEqualTo(RuleCode.RAPID_DRAIN);
        assertThat(result.get().severity()).isEqualTo(Severity.HIGH);
        assertThat(result.get().detailsJson())
                .isEqualTo("{\"amount\":8000,\"balanceBefore\":10000,\"percent\":80,\"thresholdPercent\":80}");
    }

    @Test
    void doesNotFlagSeventyNinePointNinePercent() {
        // balance before = 2,001 + 7,999 = 10,000; 79.99 %
        assertThat(rule.evaluate(UUID.randomUUID(), event(7_999, 2_001))).isEmpty();
    }

    @Test
    void flagsAFullDrain() {
        assertThat(rule.evaluate(UUID.randomUUID(), event(50_000, 0))).isPresent();
    }

    @Test
    void ignoresSmallBalancesToAvoidNoise() {
        // balance before = 9,999 is below the 10,000 minimum, even though the whole balance was drained
        assertThat(rule.evaluate(UUID.randomUUID(), event(9_999, 0))).isEmpty();
    }

    @Test
    void usesExactArithmeticForHugeAmounts() {
        long huge = Long.MAX_VALUE / 2;
        // 90 % of a very large balance: amount * 100 would overflow a long
        assertThat(rule.evaluate(UUID.randomUUID(), event(huge, huge / 9))).isPresent();
        assertThat(rule.evaluate(UUID.randomUUID(), event(huge / 10, huge))).isEmpty();
    }

    @Test
    void cooldownComesFromConfiguration() {
        assertThat(rule.cooldown().toSeconds()).isEqualTo(300);
        assertThat(rule.code()).isEqualTo(RuleCode.RAPID_DRAIN);
    }

    private static TransferCompletedEvent event(long amount, long balanceAfter) {
        return new TransferCompletedEvent(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                amount, "INR", balanceAfter, amount, Instant.parse("2026-01-01T00:00:00Z"));
    }
}
