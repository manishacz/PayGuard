package com.payguard.fraud.alert.relay;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;

import com.payguard.fraud.alert.FraudAlert;
import com.payguard.fraud.alert.FraudAlertRepository;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionOperations;

/**
 * Publishes unpublished {@code fraud_alerts} rows to Kafka with the same algorithm as payment-service's outbox
 * relay (ADR-0005): lock the oldest rows with {@code FOR UPDATE SKIP LOCKED}, publish sequentially, wait for each
 * acknowledgement, stop at the first failure, commit only the acknowledged prefix. At-least-once; downstream
 * consumers deduplicate on the {@code eventId} header (the alert id).
 */
@Component
@ConditionalOnProperty(prefix = "payguard.fraud.alert-relay", name = "enabled", havingValue = "true", matchIfMissing = true)
public class AlertRelay {

    private static final Logger log = LoggerFactory.getLogger(AlertRelay.class);

    private final FraudAlertRepository alertRepository;
    private final AlertPublisher publisher;
    private final TransactionOperations transactionOperations;
    private final AlertRelayProperties properties;

    public AlertRelay(FraudAlertRepository alertRepository,
                      AlertPublisher publisher,
                      TransactionOperations transactionOperations,
                      AlertRelayProperties properties) {
        this.alertRepository = alertRepository;
        this.publisher = publisher;
        this.transactionOperations = transactionOperations;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${payguard.fraud.alert-relay.fixed-delay-ms:500}",
            initialDelayString = "${payguard.fraud.alert-relay.initial-delay-ms:1000}")
    public void poll() {
        try {
            relayBatch();
        } catch (RuntimeException e) {
            log.error("alert_poll_failed", e);
        }
    }

    /**
     * Publishes one batch.
     *
     * @return the number of alerts acknowledged and marked published
     */
    public int relayBatch() {
        Integer published = transactionOperations.execute(status -> publishLockedBatch());
        return published == null ? 0 : published;
    }

    private int publishLockedBatch() {
        List<FraudAlert> batch = alertRepository.lockUnpublishedBatch(properties.batchSize());
        if (batch.isEmpty()) {
            return 0;
        }

        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(properties.maxCycleMs());
        int published = 0;
        for (FraudAlert alert : batch) {
            if (published > 0 && System.nanoTime() > deadline) {
                break;
            }
            try {
                publisher.publish(alert);
            } catch (RuntimeException e) {
                log.warn("alert_publish_failed alertId={} publishedThisCycle={}", alert.getId(), published, e);
                break;
            }
            alert.markPublished(Instant.now());
            published++;
        }
        return published;
    }
}
