package com.payguard.fraud.rules;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

import com.payguard.fraud.event.TransferCompletedEvent;
import com.payguard.fraud.redis.SlidingWindowCounter;

import org.springframework.stereotype.Component;

/**
 * Too many transfers from one account in a short event-time window (default: more than 5 in 60 seconds).
 */
@Component
public class VelocityRule implements FraudRule {

    private final SlidingWindowCounter counter;
    private final FraudRulesProperties.Velocity properties;

    public VelocityRule(SlidingWindowCounter counter, FraudRulesProperties properties) {
        this.counter = counter;
        this.properties = properties.velocity();
    }

    @Override
    public RuleCode code() {
        return RuleCode.VELOCITY;
    }

    @Override
    public Duration cooldown() {
        return Duration.ofSeconds(properties.cooldownSeconds());
    }

    @Override
    public Optional<RuleResult> evaluate(UUID eventId, TransferCompletedEvent event) {
        String key = "fraud:velocity:" + event.fromAccountId();
        long count = counter.record(key, eventId, event.occurredAt(), Duration.ofSeconds(properties.windowSeconds()));
        if (count <= properties.maxTransfers()) {
            return Optional.empty();
        }
        String details = "{\"count\":%d,\"windowSeconds\":%d,\"threshold\":%d}"
                .formatted(count, properties.windowSeconds(), properties.maxTransfers());
        return Optional.of(new RuleResult(RuleCode.VELOCITY, Severity.MEDIUM, details));
    }
}
