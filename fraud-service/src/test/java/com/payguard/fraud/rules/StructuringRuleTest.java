package com.payguard.fraud.rules;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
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

/**
 * Defaults under test: threshold 1,000,000, band 10 % (so 900,000 up to 999,999), 3 occurrences in 24 hours.
 */
@ExtendWith(MockitoExtension.class)
class StructuringRuleTest {

    @Mock
    private SlidingWindowCounter counter;

    private StructuringRule rule;

    @BeforeEach
    void setUp() {
        rule = new StructuringRule(counter, TestEvents.defaultRules());
    }

    @Test
    void amountsOutsideTheBandAreNotTrackedAtAll() {
        assertThat(rule.evaluate(UUID.randomUUID(), event(899_999))).isEmpty();
        assertThat(rule.evaluate(UUID.randomUUID(), event(1_000_000))).isEmpty();
        assertThat(rule.evaluate(UUID.randomUUID(), event(5_000_000))).isEmpty();

        verify(counter, never()).record(any(), any(), any(), any());
    }

    @Test
    void bandBoundariesAreInclusiveBelowAndExclusiveAtTheThreshold() {
        when(counter.record(any(), any(), any(), any())).thenReturn(1L);

        rule.evaluate(UUID.randomUUID(), event(900_000));
        rule.evaluate(UUID.randomUUID(), event(999_999));

        verify(counter, org.mockito.Mockito.times(2)).record(any(), any(), any(), any());
    }

    @Test
    void doesNotFlagTwoInBandTransfers() {
        UUID eventId = UUID.randomUUID();
        TransferCompletedEvent event = event(950_000);
        when(counter.record(any(), any(), any(), any())).thenReturn(2L);

        assertThat(rule.evaluate(eventId, event)).isEmpty();
    }

    @Test
    void flagsThreeInBandTransfersInTheWindow() {
        UUID eventId = UUID.randomUUID();
        TransferCompletedEvent event = event(950_000);
        when(counter.record(any(), any(), any(), any())).thenReturn(3L);

        Optional<RuleResult> result = rule.evaluate(eventId, event);

        assertThat(result).isPresent();
        assertThat(result.get().code()).isEqualTo(RuleCode.STRUCTURING);
        assertThat(result.get().severity()).isEqualTo(Severity.HIGH);
        assertThat(result.get().detailsJson())
                .isEqualTo("{\"occurrences\":3,\"bandLow\":900000,\"bandHigh\":1000000,\"windowHours\":24}");
        verify(counter).record(eq("fraud:structuring:" + event.fromAccountId()), eq(eventId),
                eq(event.occurredAt()), eq(Duration.ofHours(24)));
    }

    private static TransferCompletedEvent event(long amount) {
        return new TransferCompletedEvent(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                amount, "INR", 50_000_000, amount, Instant.parse("2026-01-01T00:00:00Z"));
    }
}
