package com.payguard.fraud.rules;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import com.payguard.fraud.event.TransferCompletedEvent;
import com.payguard.fraud.redis.SlidingWindowCounter;
import com.payguard.fraud.support.TestEvents;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class VelocityRuleTest {

    private static final Duration WINDOW = Duration.ofSeconds(60);

    @Mock
    private SlidingWindowCounter counter;

    private VelocityRule rule;

    @BeforeEach
    void setUp() {
        rule = new VelocityRule(counter, TestEvents.defaultRules());
    }

    @Test
    void doesNotFlagFiveTransfersInTheWindow() {
        UUID eventId = UUID.randomUUID();
        TransferCompletedEvent event = event();
        when(counter.record(any(), any(), any(), any())).thenReturn(5L);

        assertThat(rule.evaluate(eventId, event)).isEmpty();
    }

    @Test
    void flagsTheSixthTransferWithEvidence() {
        UUID eventId = UUID.randomUUID();
        TransferCompletedEvent event = event();
        when(counter.record(any(), any(), any(), any())).thenReturn(6L);

        Optional<RuleResult> result = rule.evaluate(eventId, event);

        assertThat(result).isPresent();
        assertThat(result.get().code()).isEqualTo(RuleCode.VELOCITY);
        assertThat(result.get().severity()).isEqualTo(Severity.MEDIUM);
        assertThat(result.get().detailsJson()).isEqualTo("{\"count\":6,\"windowSeconds\":60,\"threshold\":5}");
    }

    @Test
    void tracksTheWindowPerSenderUsingEventTimeAndTheEventIdAsMember() {
        UUID eventId = UUID.randomUUID();
        TransferCompletedEvent event = event();
        when(counter.record(any(), any(), any(), any())).thenReturn(1L);

        rule.evaluate(eventId, event);

        verify(counter).record(
                eq("fraud:velocity:" + event.fromAccountId()), eq(eventId), eq(event.occurredAt()), eq(WINDOW));
    }

    @Test
    void cooldownComesFromConfiguration() {
        assertThat(rule.cooldown()).isEqualTo(Duration.ofSeconds(60));
        assertThat(rule.code()).isEqualTo(RuleCode.VELOCITY);
    }

    private static TransferCompletedEvent event() {
        return new TransferCompletedEvent(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                100, "INR", 5_000_000, 100, Instant.parse("2026-01-01T00:00:30Z"));
    }
}
