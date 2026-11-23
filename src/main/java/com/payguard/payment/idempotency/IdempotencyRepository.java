package com.payguard.payment.idempotency;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface IdempotencyRepository extends JpaRepository<IdempotencyRecord, String> {

    /**
     * Atomically claims a key. Returns 1 if this call inserted the row, 0 if the key already existed.
     * Safe under concurrency: PostgreSQL resolves the unique-key race, exactly one caller gets 1.
     */
    @Modifying
    @Query(value = "INSERT INTO idempotency_records (idempotency_key, request_hash, status) "
            + "VALUES (:idempotencyKey, :requestHash, 'IN_PROGRESS') "
            + "ON CONFLICT (idempotency_key) DO NOTHING",
            nativeQuery = true)
    int insertIfAbsent(@Param("idempotencyKey") String idempotencyKey,
                       @Param("requestHash") String requestHash);

    /**
     * Compare-and-set status change. Returns 1 if the row was in {@code expectedStatus} and was updated,
     * 0 otherwise (someone else moved it first).
     */
    @Modifying
    @Query("update IdempotencyRecord r set r.status = :newStatus, r.responsePayload = :responsePayload "
            + "where r.idempotencyKey = :idempotencyKey and r.status = :expectedStatus")
    int transition(@Param("idempotencyKey") String idempotencyKey,
                   @Param("expectedStatus") IdempotencyStatus expectedStatus,
                   @Param("newStatus") IdempotencyStatus newStatus,
                   @Param("responsePayload") String responsePayload);
}
