package com.payguard.fraud.alert;

import java.util.List;
import java.util.UUID;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

public interface FraudAlertRepository extends JpaRepository<FraudAlert, UUID> {

    long countByPublishedFalse();

    List<FraudAlert> findBySourceEventId(UUID sourceEventId);

    Page<FraudAlert> findByStatus(AlertStatus status, Pageable pageable);

    Page<FraudAlert> findByAccountId(UUID accountId, Pageable pageable);

    Page<FraudAlert> findByStatusAndAccountId(AlertStatus status, UUID accountId, Pageable pageable);

    /**
     * Locks the oldest unpublished alerts for the alert relay ({@code FOR UPDATE SKIP LOCKED}), oldest first.
     * Must run inside the relay's transaction.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    @Query(value = "SELECT * FROM fraud_alerts WHERE published = FALSE "
            + "ORDER BY created_at, id LIMIT :batchSize FOR UPDATE SKIP LOCKED",
            nativeQuery = true)
    List<FraudAlert> lockUnpublishedBatch(@Param("batchSize") int batchSize);
}
