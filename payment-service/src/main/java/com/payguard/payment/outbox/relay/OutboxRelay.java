package com.payguard.payment.outbox.relay;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;

import com.payguard.payment.outbox.OutboxEvent;
import com.payguard.payment.outbox.OutboxRepository;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionOperations;

/**
 * Polling publisher for the transactional outbox (ADR-0005).
 * <p>
 * Each poll runs in one transaction: lock the oldest unpublished rows ({@code FOR UPDATE SKIP LOCKED}), publish
 * them <b>sequentially</b> in {@code (created_at, id)} order, wait for each broker acknowledgement, stop at the first
 * failure, and commit {@code published = true} for the acknowledged prefix only.
 * <ul>
 *   <li>Per-key order is preserved even when a send fails: nothing after the failed event is sent in that poll.</li>
 *   <li>Delivery is at-least-once: a crash after an acknowledgement but before the commit republishes that event,
 *       which consumers absorb by deduplicating on the {@code eventId} header (ADR-0006).</li>
 *   <li>Run one active relay. {@code SKIP LOCKED} only guards against overlapping instances; several relays would
 *       trade ordering for throughput.</li>
 * </ul>
 */
@Component
@ConditionalOnProperty(prefix = "payguard.outbox.relay", name = "enabled", havingValue = "true")
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxRepository outboxRepository;
    private final OutboxPublisher publisher;
    private final TransactionOperations transactionOperations;
    private final OutboxRelayProperties properties;

    public OutboxRelay(OutboxRepository outboxRepository,
                       OutboxPublisher publisher,
                       TransactionOperations transactionOperations,
                       OutboxRelayProperties properties) {
        this.outboxRepository = outboxRepository;
        this.publisher = publisher;
        this.transactionOperations = transactionOperations;
        this.properties = properties;
    }

    /** Scheduler entry point. A fixed delay means a slow poll never overlaps the next one. */
    @Scheduled(fixedDelayString = "${payguard.outbox.relay.fixed-delay-ms:500}",
            initialDelayString = "${payguard.outbox.relay.initial-delay-ms:1000}")
    public void poll() {
        try {
            relayBatch();
        } catch (RuntimeException e) {
            // Database trouble: nothing was marked published, so the next poll simply retries.
            log.error("outbox_poll_failed", e);
        }
    }

    /**
     * Publishes one batch.
     *
     * @return the number of events acknowledged and marked published
     */
    public int relayBatch() {
        Integer published = transactionOperations.execute(status -> publishLockedBatch());
        return published == null ? 0 : published;
    }

    private int publishLockedBatch() {
        List<OutboxEvent> batch = outboxRepository.lockUnpublishedBatch(properties.batchSize());
        if (batch.isEmpty()) {
            return 0;
        }

        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(properties.maxCycleMs());
        int published = 0;
        for (OutboxEvent event : batch) {
            if (published > 0 && System.nanoTime() > deadline) {
                log.info("outbox_cycle_budget_reached published={} remaining={}", published, batch.size() - published);
                break;
            }
            try {
                publisher.publish(event);
            } catch (RuntimeException e) {
                log.warn("outbox_publish_failed eventId={} key={} publishedThisCycle={}",
                        event.getId(), event.getPartitionKey(), published, e);
                break;
            }
            event.markPublished(Instant.now());
            published++;
            log.debug("outbox_published eventId={} key={}", event.getId(), event.getPartitionKey());
        }
        return published;
    }
}
