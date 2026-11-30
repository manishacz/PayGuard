package com.payguard.payment.outbox;

import java.time.Instant;
import java.util.UUID;

import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Writes outbox rows. Propagation is MANDATORY: an event must commit or roll back together with the
 * ledger entries it describes, so calling this outside a transaction is a programming error.
 */
@Component
public class OutboxWriter {

    static final String AGGREGATE_TRANSFER = "TRANSFER";
    static final String EVENT_TRANSFER_COMPLETED = "TRANSFER_COMPLETED";

    private final OutboxRepository outboxRepository;

    public OutboxWriter(OutboxRepository outboxRepository) {
        this.outboxRepository = outboxRepository;
    }

    /**
     * The partition key is the sending account, so every event for one account lands on one partition
     * and is consumed in order.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public OutboxEvent recordTransferCompleted(UUID transferId, UUID fromAccountId, UUID toAccountId,
                                               long amount, String currency,
                                               long fromBalanceAfter, long toBalanceAfter) {
        String payload = transferCompletedPayload(transferId, fromAccountId, toAccountId, amount, currency,
                fromBalanceAfter, toBalanceAfter);
        return outboxRepository.save(new OutboxEvent(
                AGGREGATE_TRANSFER, transferId, EVENT_TRANSFER_COMPLETED, fromAccountId.toString(), payload));
    }

    /**
     * Builds the JSON by hand: every value is a UUID, a number, an ISO-4217 code validated against
     * {@code ^[A-Z]{3}$}, or an ISO timestamp, so nothing needs escaping. Matches
     * {@code docs/contracts/transfer-completed.v1.json}.
     */
    static String transferCompletedPayload(UUID transferId, UUID fromAccountId, UUID toAccountId,
                                           long amount, String currency,
                                           long fromBalanceAfter, long toBalanceAfter) {
        return ("{\"transferId\":\"%s\",\"fromAccountId\":\"%s\",\"toAccountId\":\"%s\","
                + "\"amount\":%d,\"currency\":\"%s\","
                + "\"fromBalanceAfter\":%d,\"toBalanceAfter\":%d,\"occurredAt\":\"%s\"}")
                .formatted(transferId, fromAccountId, toAccountId, amount, currency,
                        fromBalanceAfter, toBalanceAfter, Instant.now());
    }
}
