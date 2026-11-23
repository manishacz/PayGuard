package com.payguard.payment.idempotency;

/**
 * Lifecycle of an Idempotency-Key.
 * <ul>
 *   <li>{@code IN_PROGRESS} - claimed, the transfer is executing.</li>
 *   <li>{@code COMPLETED} - the transfer committed; the cached response is replayed on retries.</li>
 *   <li>{@code FAILED} - the transfer was rolled back; the same key and payload may be retried.</li>
 * </ul>
 */
public enum IdempotencyStatus {
    IN_PROGRESS,
    COMPLETED,
    FAILED
}
