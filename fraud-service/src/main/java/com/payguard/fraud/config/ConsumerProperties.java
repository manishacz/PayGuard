package com.payguard.fraud.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Consumer settings under {@code payguard.fraud.consumer}.
 *
 * @param concurrency              listener threads (one per partition at most)
 * @param transientBackoffInitialMs first wait after a Redis/database outage
 * @param transientBackoffMaxMs     cap for the exponentially growing wait
 * @param otherRetries              retries for an unexpected failure before dead-lettering
 * @param otherRetryIntervalMs      wait between those retries
 */
@ConfigurationProperties(prefix = "payguard.fraud.consumer")
public record ConsumerProperties(
        @DefaultValue("3") int concurrency,
        @DefaultValue("1000") long transientBackoffInitialMs,
        @DefaultValue("30000") long transientBackoffMaxMs,
        @DefaultValue("3") long otherRetries,
        @DefaultValue("1000") long otherRetryIntervalMs) {
}
