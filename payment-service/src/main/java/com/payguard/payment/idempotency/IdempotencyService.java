package com.payguard.payment.idempotency;

import com.payguard.payment.common.error.IdempotencyConflictException;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Idempotency-Key lifecycle.
 * <ul>
 *   <li>{@link #claim} and {@link #fail} run in their own short transactions so the claim is visible to
 *       concurrent requests immediately and survives the rollback of a failed transfer.</li>
 *   <li>{@link #complete} joins the transfer's transaction, so "money moved" and "key COMPLETED"
 *       commit atomically.</li>
 * </ul>
 * Known Phase 1 limitation: if the process dies between {@code claim} and commit, the key stays
 * IN_PROGRESS and retries get 409 until it is cleaned up (a lease/expiry is planned for a later phase).
 */
@Service
public class IdempotencyService {

    private final IdempotencyRepository repository;

    public IdempotencyService(IdempotencyRepository repository) {
        this.repository = repository;
    }

    /**
     * Result of {@link #claim}: either this caller may execute the transfer, or a cached response must be replayed.
     */
    public record Claim(boolean replay, String cachedResponse) {

        public static Claim acquired() {
            return new Claim(false, null);
        }

        public static Claim replayOf(String cachedResponse) {
            return new Claim(true, cachedResponse);
        }
    }

    /**
     * Tries to claim {@code key} for a request with fingerprint {@code requestHash}.
     *
     * @return {@code acquired} for a new (or previously FAILED) key, {@code replayOf} for a COMPLETED key
     * @throws IdempotencyConflictException 409 if the key was used with a different payload or is still in flight
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public Claim claim(String key, String requestHash) {
        if (repository.insertIfAbsent(key, requestHash) == 1) {
            return Claim.acquired();
        }

        IdempotencyRecord existing = repository.findById(key)
                .orElseThrow(() -> IdempotencyConflictException.requestInFlight(key));

        if (!existing.getRequestHash().equals(requestHash)) {
            throw IdempotencyConflictException.keyReuse(key);
        }

        switch (existing.getStatus()) {
            case COMPLETED:
                return Claim.replayOf(existing.getResponsePayload());
            case FAILED:
                // The earlier attempt rolled back. Exactly one concurrent retry wins this compare-and-set.
                if (repository.transition(key, IdempotencyStatus.FAILED, IdempotencyStatus.IN_PROGRESS, null) == 1) {
                    return Claim.acquired();
                }
                throw IdempotencyConflictException.requestInFlight(key);
            case IN_PROGRESS:
            default:
                throw IdempotencyConflictException.requestInFlight(key);
        }
    }

    /**
     * Marks the key COMPLETED with the response to replay. Must be called inside the transfer's transaction.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void complete(String key, String responsePayload) {
        IdempotencyRecord record = repository.findById(key)
                .orElseThrow(() -> new IllegalStateException("Idempotency record missing for key " + key));
        record.markCompleted(responsePayload);
    }

    /**
     * Marks an IN_PROGRESS key FAILED after its transfer rolled back, so the client can retry safely.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void fail(String key, String errorCode) {
        String payload = "{\"error\":\"" + errorCode + "\"}";
        repository.transition(key, IdempotencyStatus.IN_PROGRESS, IdempotencyStatus.FAILED, payload);
    }
}
