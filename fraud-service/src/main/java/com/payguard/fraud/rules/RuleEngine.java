package com.payguard.fraud.rules;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import com.payguard.fraud.event.TransferCompletedEvent;
import com.payguard.fraud.redis.CooldownGate;

import org.springframework.stereotype.Service;

/**
 * Runs every rule against an event and keeps the hits that are allowed to raise an alert.
 */
@Service
public class RuleEngine {

    private final List<FraudRule> rules;
    private final CooldownGate cooldownGate;

    public RuleEngine(List<FraudRule> rules, CooldownGate cooldownGate) {
        this.rules = List.copyOf(rules);
        this.cooldownGate = cooldownGate;
    }

    /**
     * Rules are independent: one firing never skips another, and every rule sees every event so its window
     * state is complete even while its alerts are in cooldown.
     */
    public List<RuleResult> evaluate(UUID eventId, TransferCompletedEvent event) {
        List<RuleResult> hits = new ArrayList<>();
        for (FraudRule rule : rules) {
            Optional<RuleResult> result = rule.evaluate(eventId, event);
            if (result.isPresent()
                    && cooldownGate.tryAcquire(rule.code(), event.fromAccountId(), eventId, rule.cooldown())) {
                hits.add(result.get());
            }
        }
        return hits;
    }
}
