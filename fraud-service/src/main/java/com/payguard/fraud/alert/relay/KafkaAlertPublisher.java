package com.payguard.fraud.alert.relay;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.payguard.fraud.alert.FraudAlert;
import com.payguard.fraud.event.FraudAlertRaisedEvent;
import com.payguard.fraud.event.Topics;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Publishes an alert as a {@code FraudAlertRaised} v1 JSON string keyed by account id, with the
 * {@code eventId}, {@code eventType} and {@code schemaVersion} headers, and waits for the acknowledgement.
 */
@Component
@ConditionalOnProperty(prefix = "payguard.fraud.alert-relay", name = "enabled", havingValue = "true", matchIfMissing = true)
public class KafkaAlertPublisher implements AlertPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final AlertRelayProperties properties;

    public KafkaAlertPublisher(KafkaTemplate<String, String> kafkaTemplate, AlertRelayProperties properties) {
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
    }

    @Override
    public void publish(FraudAlert alert) {
        FraudAlertRaisedEvent event = new FraudAlertRaisedEvent(
                alert.getId(), alert.getSourceEventId(), alert.getTransferId(), alert.getAccountId(),
                alert.getRuleCode().name(), alert.getSeverity().name(), alert.getDetails(),
                alert.getOccurredAt(), alert.getCreatedAt() != null ? alert.getCreatedAt() : Instant.now());

        ProducerRecord<String, String> record =
                new ProducerRecord<>(properties.topic(), alert.getAccountId().toString(), event.toJson());
        record.headers().add(Topics.HEADER_EVENT_ID, utf8(alert.getId().toString()));
        record.headers().add(Topics.HEADER_EVENT_TYPE, utf8(Topics.EVENT_TYPE_FRAUD_ALERT_RAISED));
        record.headers().add(Topics.HEADER_SCHEMA_VERSION, utf8(Topics.SCHEMA_VERSION));

        try {
            kafkaTemplate.send(record).get(properties.sendTimeoutMs(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AlertPublishException("Interrupted while publishing alert " + alert.getId(), e);
        } catch (ExecutionException | TimeoutException e) {
            throw new AlertPublishException("Broker did not acknowledge alert " + alert.getId(), e);
        }
    }

    private static byte[] utf8(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
