package com.payguard.payment.outbox.relay;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.payguard.payment.outbox.OutboxEvent;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Sends the stored JSON, byte for byte, to Kafka and waits for the acknowledgement.
 * <p>
 * The value is the outbox payload verbatim (no re-serialisation) and the producer uses plain String serialisers,
 * so no {@code __TypeId__} header is added and consumers never depend on this service's class names.
 */
@Component
@ConditionalOnProperty(prefix = "payguard.outbox.relay", name = "enabled", havingValue = "true")
public class KafkaOutboxPublisher implements OutboxPublisher {

    public static final String HEADER_EVENT_ID = "eventId";
    public static final String HEADER_EVENT_TYPE = "eventType";
    public static final String HEADER_SCHEMA_VERSION = "schemaVersion";
    public static final String SCHEMA_VERSION = "1";

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final OutboxRelayProperties properties;

    public KafkaOutboxPublisher(KafkaTemplate<String, String> kafkaTemplate, OutboxRelayProperties properties) {
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
    }

    @Override
    public void publish(OutboxEvent event) {
        ProducerRecord<String, String> record =
                new ProducerRecord<>(properties.topic(), event.getPartitionKey(), event.getPayload());
        record.headers().add(HEADER_EVENT_ID, utf8(event.getId().toString()));
        record.headers().add(HEADER_EVENT_TYPE, utf8(event.getEventType()));
        record.headers().add(HEADER_SCHEMA_VERSION, utf8(SCHEMA_VERSION));

        try {
            kafkaTemplate.send(record).get(properties.sendTimeoutMs(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new OutboxPublishException("Interrupted while publishing outbox event " + event.getId(), e);
        } catch (ExecutionException | TimeoutException e) {
            throw new OutboxPublishException("Broker did not acknowledge outbox event " + event.getId(), e);
        }
    }

    private static byte[] utf8(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
