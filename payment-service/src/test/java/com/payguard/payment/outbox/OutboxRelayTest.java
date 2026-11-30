package com.payguard.payment.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.UUID;

import com.payguard.payment.outbox.relay.OutboxPublishException;
import com.payguard.payment.outbox.relay.OutboxPublisher;
import com.payguard.payment.outbox.relay.OutboxRelay;
import com.payguard.payment.outbox.relay.OutboxRelayProperties;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.transaction.support.TransactionOperations;

/**
 * Unit tests for the relay's batch logic: ordering, acked-prefix semantics and the cycle budget.
 */
@ExtendWith(MockitoExtension.class)
class OutboxRelayTest {

    private static final int BATCH_SIZE = 100;

    @Mock
    private OutboxRepository repository;
    @Mock
    private OutboxPublisher publisher;

    @Test
    void publishesTheWholeBatchInOrderAndMarksEveryEventPublished() {
        OutboxEvent first = event("key-a", 1);
        OutboxEvent second = event("key-a", 2);
        OutboxEvent third = event("key-b", 3);
        when(repository.lockUnpublishedBatch(BATCH_SIZE)).thenReturn(List.of(first, second, third));

        int published = relay(10_000).relayBatch();

        assertThat(published).isEqualTo(3);
        InOrder order = inOrder(publisher);
        order.verify(publisher).publish(first);
        order.verify(publisher).publish(second);
        order.verify(publisher).publish(third);
        assertThat(List.of(first, second, third)).allSatisfy(event -> {
            assertThat(event.isPublished()).isTrue();
            assertThat(event.getPublishedAt()).isNotNull();
        });
    }

    @Test
    void stopsAtTheFirstFailureAndMarksOnlyTheAckedPrefix() {
        OutboxEvent first = event("key-a", 1);
        OutboxEvent second = event("key-a", 2);
        OutboxEvent third = event("key-a", 3);
        when(repository.lockUnpublishedBatch(BATCH_SIZE)).thenReturn(List.of(first, second, third));
        doNothing().when(publisher).publish(first);
        doThrow(new OutboxPublishException("broker timeout", new RuntimeException()))
                .when(publisher).publish(second);

        int published = relay(10_000).relayBatch();

        assertThat(published).isEqualTo(1);
        assertThat(first.isPublished()).isTrue();
        assertThat(second.isPublished()).isFalse();
        assertThat(third.isPublished()).isFalse();
        // The third event must never be attempted: sending it would overtake the failed second one.
        verify(publisher, never()).publish(third);
    }

    @Test
    void anUnexpectedRuntimeErrorFromThePublisherAlsoStopsTheBatch() {
        OutboxEvent first = event("key-a", 1);
        OutboxEvent second = event("key-a", 2);
        when(repository.lockUnpublishedBatch(BATCH_SIZE)).thenReturn(List.of(first, second));
        doThrow(new IllegalStateException("producer closed")).when(publisher).publish(first);

        int published = relay(10_000).relayBatch();

        assertThat(published).isZero();
        assertThat(first.isPublished()).isFalse();
        verify(publisher, never()).publish(second);
    }

    @Test
    void anEmptyBatchPublishesNothing() {
        when(repository.lockUnpublishedBatch(BATCH_SIZE)).thenReturn(List.of());

        assertThat(relay(10_000).relayBatch()).isZero();

        verifyNoInteractions(publisher);
    }

    @Test
    void theCycleBudgetBoundsHowLongOneTransactionHoldsItsLocks() {
        OutboxEvent first = event("key-a", 1);
        OutboxEvent second = event("key-a", 2);
        OutboxEvent third = event("key-a", 3);
        when(repository.lockUnpublishedBatch(BATCH_SIZE)).thenReturn(List.of(first, second, third));
        doAnswer(invocation -> {
            Thread.sleep(40);
            return null;
        }).when(publisher).publish(any(OutboxEvent.class));

        // 1 ms budget: the first event is always attempted, then the budget is exhausted.
        int published = relay(1).relayBatch();

        assertThat(published).isEqualTo(1);
        assertThat(first.isPublished()).isTrue();
        assertThat(second.isPublished()).isFalse();
        assertThat(third.isPublished()).isFalse();
    }

    private OutboxRelay relay(long maxCycleMs) {
        OutboxRelayProperties properties = new OutboxRelayProperties(
                true, "payments.transfers.completed", 3, (short) 1, BATCH_SIZE, 0, 0, 8_000, maxCycleMs);
        return new OutboxRelay(repository, publisher, TransactionOperations.withoutTransaction(), properties);
    }

    private static OutboxEvent event(String key, int sequence) {
        return new OutboxEvent("TRANSFER", UUID.randomUUID(), "TRANSFER_COMPLETED", key,
                "{\"sequence\":" + sequence + "}");
    }
}
