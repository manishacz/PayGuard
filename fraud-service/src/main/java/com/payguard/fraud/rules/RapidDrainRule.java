package com.payguard.fraud.rules;

import java.math.BigInteger;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

import com.payguard.fraud.event.TransferCompletedEvent;

import org.springframework.stereotype.Component;

/**
 * A single transfer that takes at least {@code percent} of the sender's balance (default 80%).
 * Stateless: the event already carries the balance after the transfer, so the balance before is
 * {@code fromBalanceAfter + amount}. Uses exact integer arithmetic, never floating point.
 */
@Component
public class RapidDrainRule implements FraudRule {

    private final FraudRulesProperties.RapidDrain properties;

    public RapidDrainRule(FraudRulesProperties properties) {
        this.properties = properties.rapidDrain();
    }

    @Override
    public RuleCode code() {
        return RuleCode.RAPID_DRAIN;
    }

    @Override
    public Duration cooldown() {
        return Duration.ofSeconds(properties.cooldownSeconds());
    }

    @Override
    public Optional<RuleResult> evaluate(UUID eventId, TransferCompletedEvent event) {
        long balanceBefore = event.balanceBefore();
        if (balanceBefore <= 0 || balanceBefore < properties.minBalanceBefore()) {
            return Optional.empty();
        }
        // amount / balanceBefore >= percent / 100   <=>   amount * 100 >= balanceBefore * percent
        BigInteger drained = BigInteger.valueOf(event.amount()).multiply(BigInteger.valueOf(100));
        BigInteger threshold = BigInteger.valueOf(balanceBefore).multiply(BigInteger.valueOf(properties.percent()));
        if (drained.compareTo(threshold) < 0) {
            return Optional.empty();
        }
        long actualPercent = drained.divide(BigInteger.valueOf(balanceBefore)).longValue();
        String details = "{\"amount\":%d,\"balanceBefore\":%d,\"percent\":%d,\"thresholdPercent\":%d}"
                .formatted(event.amount(), balanceBefore, actualPercent, properties.percent());
        return Optional.of(new RuleResult(RuleCode.RAPID_DRAIN, Severity.HIGH, details));
    }
}
