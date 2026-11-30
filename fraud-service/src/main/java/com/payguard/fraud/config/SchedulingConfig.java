package com.payguard.fraud.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Enables {@code @Scheduled} for the alert relay.
 */
@Configuration
@EnableScheduling
public class SchedulingConfig {
}
