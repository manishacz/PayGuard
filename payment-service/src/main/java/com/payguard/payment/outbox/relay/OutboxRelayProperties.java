package com.payguard.payment.outbox.relay;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Settings under {@code payguard.outbox.relay}.
 *
 * @param enabled        master switch for the relay, its publisher and its topic bean
 * @param topic          destination topic
 * @param partitions     partitions used when the topic is created
 * @param replicas       replication factor used when the topic is created
 * @param batchSize      maximum rows locked per poll
 * @param initialDelayMs delay before the first poll
 * @param fixedDelayMs   pause between the end of one poll and the start of the next
 * @param sendTimeoutMs  how long to wait for one broker acknowledgement
 * @param maxCycleMs     time budget per poll; bounds how long a database connection is held while Kafka is slow
 */
@ConfigurationProperties(prefix = "payguard.outbox.relay")
public record OutboxRelayProperties(
        @DefaultValue("false") boolean enabled,
        @DefaultValue("payments.transfers.completed") String topic,
        @DefaultValue("3") int partitions,
        @DefaultValue("1") short replicas,
        @DefaultValue("100") int batchSize,
        @DefaultValue("1000") long initialDelayMs,
        @DefaultValue("500") long fixedDelayMs,
        @DefaultValue("8000") long sendTimeoutMs,
        @DefaultValue("10000") long maxCycleMs) {
}
