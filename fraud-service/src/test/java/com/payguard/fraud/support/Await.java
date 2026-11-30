package com.payguard.fraud.support;

import java.time.Duration;
import java.util.function.BooleanSupplier;

/**
 * Minimal polling helper so the tests do not depend on an extra library.
 */
public final class Await {

    private Await() {
    }

    /** Polls {@code condition} every 100 ms and fails with {@code description} if it is not true within {@code timeout}. */
    public static void until(String description, Duration timeout, BooleanSupplier condition) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            sleep(100);
        }
        if (!condition.getAsBoolean()) {
            throw new AssertionError("Timed out after " + timeout + " waiting for: " + description);
        }
    }

    public static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted", e);
        }
    }
}
