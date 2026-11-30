package com.payguard.fraud.consumer;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import com.payguard.fraud.event.MalformedEventException;
import com.payguard.fraud.event.Topics;
import com.payguard.fraud.event.TransferCompletedEvent;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Blocking consumer of {@code payments.transfers.completed}. The offset is acknowledged only after the processing
 * transaction commits (manual ack), so a crash can only cause a redelivery, never a lost event.
 * <p>
 * Any exception propagates to the container's error handler (retry, or dead-letter); this class never swallows one.
 */
@Component
public class TransferCompletedListener {

    private final TransferEventProcessor processor;

    public TransferCompletedListener(TransferEventProcessor processor) {
        this.processor = processor;
    }

    @KafkaListener(topics = Topics.TRANSFERS_COMPLETED,
            groupId = "${spring.kafka.consumer.group-id:fraud-service}",
            autoStartup = "${payguard.fraud.consumer.auto-startup:true}")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        UUID eventId = eventId(record);
        TransferCompletedEvent event = TransferCompletedEvent.fromJson(record.value());
        processor.process(eventId, event);
        acknowledgment.acknowledge();
    }

    private static UUID eventId(ConsumerRecord<String, String> record) {
        Header header = record.headers().lastHeader(Topics.HEADER_EVENT_ID);
        if (header == null) {
            throw new MalformedEventException("Missing '" + Topics.HEADER_EVENT_ID + "' header");
        }
        try {
            return UUID.fromString(new String(header.value(), StandardCharsets.UTF_8));
        } catch (IllegalArgumentException e) {
            throw new MalformedEventException("'" + Topics.HEADER_EVENT_ID + "' header is not a UUID", e);
        }
    }
}
