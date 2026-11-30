package com.payguard.fraud.alert;

import java.time.Instant;
import java.util.UUID;

import com.payguard.fraud.rules.RuleCode;
import com.payguard.fraud.rules.Severity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/**
 * A raised alert. The table doubles as the service's outbox: {@code published} flips once the alert reached Kafka.
 */
@Entity
@Table(name = "fraud_alerts")
public class FraudAlert {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    @Column(name = "id", nullable = false, updatable = false)
    private UUID id;

    @Column(name = "source_event_id", nullable = false, updatable = false)
    private UUID sourceEventId;

    @Column(name = "transfer_id", nullable = false, updatable = false)
    private UUID transferId;

    @Column(name = "account_id", nullable = false, updatable = false)
    private UUID accountId;

    @Enumerated(EnumType.STRING)
    @Column(name = "rule_code", nullable = false, updatable = false, length = 32)
    private RuleCode ruleCode;

    @Enumerated(EnumType.STRING)
    @Column(name = "severity", nullable = false, updatable = false, length = 8)
    private Severity severity;

    @Column(name = "details", nullable = false, updatable = false)
    private String details;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 16)
    private AlertStatus status;

    @Column(name = "published", nullable = false)
    private boolean published;

    @Column(name = "published_at")
    private Instant publishedAt;

    @Column(name = "occurred_at", nullable = false, updatable = false)
    private Instant occurredAt;

    /** Set by the database default; read-only here. */
    @Column(name = "created_at", nullable = false, insertable = false, updatable = false)
    private Instant createdAt;

    protected FraudAlert() {
        // required by JPA
    }

    public FraudAlert(UUID sourceEventId, UUID transferId, UUID accountId, RuleCode ruleCode,
                      Severity severity, String details, Instant occurredAt) {
        this.sourceEventId = sourceEventId;
        this.transferId = transferId;
        this.accountId = accountId;
        this.ruleCode = ruleCode;
        this.severity = severity;
        this.details = details;
        this.occurredAt = occurredAt;
        this.status = AlertStatus.OPEN;
        this.published = false;
    }

    /** Records that the broker acknowledged this alert. */
    public void markPublished(Instant at) {
        this.published = true;
        this.publishedAt = at;
    }

    public UUID getId() {
        return id;
    }

    public UUID getSourceEventId() {
        return sourceEventId;
    }

    public UUID getTransferId() {
        return transferId;
    }

    public UUID getAccountId() {
        return accountId;
    }

    public RuleCode getRuleCode() {
        return ruleCode;
    }

    public Severity getSeverity() {
        return severity;
    }

    public String getDetails() {
        return details;
    }

    public AlertStatus getStatus() {
        return status;
    }

    public boolean isPublished() {
        return published;
    }

    public Instant getPublishedAt() {
        return publishedAt;
    }

    public Instant getOccurredAt() {
        return occurredAt;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
