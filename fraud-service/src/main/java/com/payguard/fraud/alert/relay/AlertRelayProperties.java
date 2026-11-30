package com.payguard.fraud.alert.relay;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Settings under {@code payguard.fraud.alert-relay}.
 *
 * @param enabled        master switch for the relay and its publisher
 * @param topic          destination topic
 * @param partitions     partitions used when topics are created
 * @param replicas       replication factor used when topics are created
 * @param batchSize      maximum rows locked per poll
 * @param initialDelayMs delay before the first poll
 * @param fixedDelayMs   pause between the end of one poll and the start of the next
 * @param sendTimeoutMs  how long to wait for one broker acknowledgement
 * @param maxCycleMs     time budget per poll
 */
@ConfigurationProperties(prefix = "payguard.fraud.alert-relay")
public record AlertRelayProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("fraud.alerts.raised") String topic,
        @DefaultValue("3") int partitions,
        @DefaultValue("1") short replicas,
        @DefaultValue("100") int batchSize,
        @DefaultValue("1000") long initialDelayMs,
        @DefaultValue("500") long fixedDelayMs,
        @DefaultValue("8000") long sendTimeoutMs,
        @DefaultValue("10000") long maxCycleMs) {
}
