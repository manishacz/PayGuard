package com.payguard.fraud.event;

/**
 * Topic and header names shared by the consumer, the alert relay and the tests.
 * Ownership rule: the producer owns its topic; the consumer owns its dead-letter topic.
 */
public final class Topics {

    public static final String TRANSFERS_COMPLETED = "payments.transfers.completed";
    public static final String TRANSFERS_COMPLETED_DLT = TRANSFERS_COMPLETED + ".DLT";
    public static final String FRAUD_ALERTS_RAISED = "fraud.alerts.raised";

    public static final String HEADER_EVENT_ID = "eventId";
    public static final String HEADER_EVENT_TYPE = "eventType";
    public static final String HEADER_SCHEMA_VERSION = "schemaVersion";

    public static final String EVENT_TYPE_FRAUD_ALERT_RAISED = "FRAUD_ALERT_RAISED";
    public static final String SCHEMA_VERSION = "1";

    private Topics() {
    }
}
