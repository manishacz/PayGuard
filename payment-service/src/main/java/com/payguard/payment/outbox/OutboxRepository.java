package com.payguard.payment.outbox;

import java.util.List;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

public interface OutboxRepository extends JpaRepository<OutboxEvent, UUID> {

    long countByPublishedFalse();

    /**
     * Locks and returns the oldest unpublished events, oldest first.
     * <p>
     * {@code FOR UPDATE SKIP LOCKED} makes concurrent relays (for example two pods during a deploy) skip rows
     * another relay already holds instead of waiting for them or publishing them twice. The order matches the
     * partial index {@code idx_outbox_events_unpublished (created_at, id) WHERE published = FALSE}.
     * <p>
     * Must run inside the relay's transaction: the row locks last until it commits.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    @Query(value = "SELECT * FROM outbox_events WHERE published = FALSE "
            + "ORDER BY created_at, id LIMIT :batchSize FOR UPDATE SKIP LOCKED",
            nativeQuery = true)
    List<OutboxEvent> lockUnpublishedBatch(@Param("batchSize") int batchSize);
}
