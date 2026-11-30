package com.payguard.fraud.rules;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

import com.payguard.fraud.event.TransferCompletedEvent;

/**
 * One detection rule. Implementations must be safe to re-run for the same event (at-least-once delivery):
 * any Redis state they keep is keyed by {@code eventId}.
 */
public interface FraudRule {

    RuleCode code();

    /** How long a repeat alert for the same account is suppressed after this rule alerts. */
    Duration cooldown();

    /**
     * Updates the rule's state with this event and reports whether it now looks suspicious.
     * Always called for every event, even during a cooldown, so windows stay accurate.
     */
    Optional<RuleResult> evaluate(UUID eventId, TransferCompletedEvent event);
}
