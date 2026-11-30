package com.payguard.fraud.rules;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import com.payguard.fraud.event.TransferCompletedEvent;
import com.payguard.fraud.redis.CooldownGate;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class RuleEngineTest {

    private static final Duration COOLDOWN = Duration.ofSeconds(60);

    @Mock
    private FraudRule velocity;
    @Mock
    private FraudRule drain;
    @Mock
    private CooldownGate gate;

    private RuleEngine engine;
    private final UUID eventId = UUID.randomUUID();
    private final TransferCompletedEvent event = new TransferCompletedEvent(
            UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), 100, "INR", 1_000, 100,
            Instant.parse("2026-01-01T00:00:00Z"));

    @BeforeEach
    void setUp() {
        engine = new RuleEngine(List.of(velocity, drain), gate);
    }

    @Test
    void everyRuleSeesEveryEventAndAllAllowedHitsAreReturned() {
        RuleResult velocityHit = new RuleResult(RuleCode.VELOCITY, Severity.MEDIUM, "{}");
        RuleResult drainHit = new RuleResult(RuleCode.RAPID_DRAIN, Severity.HIGH, "{}");
        when(velocity.evaluate(eventId, event)).thenReturn(Optional.of(velocityHit));
        when(velocity.code()).thenReturn(RuleCode.VELOCITY);
        when(velocity.cooldown()).thenReturn(COOLDOWN);
        when(drain.evaluate(eventId, event)).thenReturn(Optional.of(drainHit));
        when(drain.code()).thenReturn(RuleCode.RAPID_DRAIN);
        when(drain.cooldown()).thenReturn(COOLDOWN);
        when(gate.tryAcquire(any(), any(), any(), any())).thenReturn(true);

        assertThat(engine.evaluate(eventId, event)).containsExactly(velocityHit, drainHit);
    }

    @Test
    void aHitInCooldownIsSuppressedButTheRuleStillSawTheEvent() {
        RuleResult velocityHit = new RuleResult(RuleCode.VELOCITY, Severity.MEDIUM, "{}");
        when(velocity.evaluate(eventId, event)).thenReturn(Optional.of(velocityHit));
        when(velocity.code()).thenReturn(RuleCode.VELOCITY);
        when(velocity.cooldown()).thenReturn(COOLDOWN);
        when(drain.evaluate(eventId, event)).thenReturn(Optional.empty());
        when(gate.tryAcquire(eq(RuleCode.VELOCITY), eq(event.fromAccountId()), eq(eventId), eq(COOLDOWN)))
                .thenReturn(false);

        assertThat(engine.evaluate(eventId, event)).isEmpty();

        verify(velocity).evaluate(eventId, event);
        verify(drain).evaluate(eventId, event);
    }

    @Test
    void noHitsMeansNoCooldownIsTaken() {
        when(velocity.evaluate(eventId, event)).thenReturn(Optional.empty());
        when(drain.evaluate(eventId, event)).thenReturn(Optional.empty());

        assertThat(engine.evaluate(eventId, event)).isEmpty();

        org.mockito.Mockito.verifyNoInteractions(gate);
    }
}
