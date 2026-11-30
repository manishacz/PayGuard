package com.payguard.fraud.idempotency;

import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, UUID> {

    /**
     * Atomically records an event id. Returns 1 if this call inserted it (first delivery), 0 if it was already
     * there (duplicate). Runs in the processing transaction, so the marker commits or rolls back with the alerts.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    @Modifying
    @Query(value = "INSERT INTO processed_events (event_id) VALUES (:eventId) ON CONFLICT (event_id) DO NOTHING",
            nativeQuery = true)
    int insertIfAbsent(@Param("eventId") UUID eventId);
}
