package com.payguard.fraud.alert;

/**
 * Review state of an alert. Phase 2 only creates OPEN alerts; the human decision arrives in Phase 3.
 */
public enum AlertStatus {
    OPEN,
    APPROVED,
    REJECTED
}
