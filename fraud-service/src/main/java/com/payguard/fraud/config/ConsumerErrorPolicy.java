package com.payguard.fraud.config;

import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.util.List;

import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Decides how a failed record is retried (ADR-0006).
 * <ul>
 *   <li>Transient infrastructure failure (Redis or database unreachable): retry <b>without limit</b> with
 *       exponential back-off capped at {@code transientBackoffMaxMs}. The partition waits; transfers are unaffected.</li>
 *   <li>Anything else unexpected: a few fixed retries, then the dead-letter topic.</li>
 * </ul>
 * Malformed records never reach this policy: they are registered as not retryable and dead-lettered at once.
 */
public class ConsumerErrorPolicy {

    private static final List<Class<? extends Throwable>> TRANSIENT_TYPES = List.of(
            DataAccessResourceFailureException.class,   // includes Redis connection failures
            TransientDataAccessException.class,          // includes query timeouts and lock timeouts
            RecoverableDataAccessException.class,
            CannotCreateTransactionException.class,      // database unreachable when opening a transaction
            SQLTransientException.class,
            SQLRecoverableException.class,
            ConnectException.class,
            SocketTimeoutException.class);

    private static final int MAX_CAUSE_DEPTH = 25;

    private final ConsumerProperties properties;

    public ConsumerErrorPolicy(ConsumerProperties properties) {
        this.properties = properties;
    }

    /** True if the exception, or any exception in its cause chain, is a transient infrastructure failure. */
    public static boolean isTransient(Throwable failure) {
        Throwable current = failure;
        for (int depth = 0; current != null && depth < MAX_CAUSE_DEPTH; depth++) {
            for (Class<? extends Throwable> type : TRANSIENT_TYPES) {
                if (type.isInstance(current)) {
                    return true;
                }
            }
            if (current.getCause() == current) {
                break;
            }
            current = current.getCause();
        }
        return false;
    }

    public BackOff backOffFor(Exception failure) {
        if (isTransient(failure)) {
            // maxElapsedTime defaults to unlimited, so this retries until the dependency is back.
            ExponentialBackOff backOff = new ExponentialBackOff(properties.transientBackoffInitialMs(), 2.0);
            backOff.setMaxInterval(properties.transientBackoffMaxMs());
            return backOff;
        }
        return new FixedBackOff(properties.otherRetryIntervalMs(), properties.otherRetries());
    }
}
