package com.payguard.fraud.rules;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

import com.payguard.fraud.event.TransferCompletedEvent;
import com.payguard.fraud.redis.SlidingWindowCounter;

import org.springframework.stereotype.Component;

/**
 * Repeated transfers sized just below a reporting threshold (structuring). Only amounts in the band
 * {@code [threshold * (100 - band)/100, threshold)} are tracked; the rule fires when at least
 * {@code minOccurrences} of them fall inside the window (default 3 in 24 hours).
 */
@Component
public class StructuringRule implements FraudRule {

    private final SlidingWindowCounter counter;
    private final FraudRulesProperties.Structuring properties;

    public StructuringRule(SlidingWindowCounter counter, FraudRulesProperties properties) {
        this.counter = counter;
        this.properties = properties.structuring();
    }

    @Override
    public RuleCode code() {
        return RuleCode.STRUCTURING;
    }

    @Override
    public Duration cooldown() {
        return Duration.ofSeconds(properties.cooldownSeconds());
    }

    @Override
    public Optional<RuleResult> evaluate(UUID eventId, TransferCompletedEvent event) {
        long high = properties.reportingThreshold();
        long low = high - Math.multiplyExact(high, (long) properties.bandPercent()) / 100;
        if (event.amount() < low || event.amount() >= high) {
            return Optional.empty();
        }

        String key = "fraud:structuring:" + event.fromAccountId();
        long occurrences = counter.record(key, eventId, event.occurredAt(), Duration.ofHours(properties.windowHours()));
        if (occurrences < properties.minOccurrences()) {
            return Optional.empty();
        }
        String details = "{\"occurrences\":%d,\"bandLow\":%d,\"bandHigh\":%d,\"windowHours\":%d}"
                .formatted(occurrences, low, high, properties.windowHours());
        return Optional.of(new RuleResult(RuleCode.STRUCTURING, Severity.HIGH, details));
    }
}
