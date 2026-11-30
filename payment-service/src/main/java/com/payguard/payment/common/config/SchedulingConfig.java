package com.payguard.payment.common.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Enables {@code @Scheduled}. Harmless when no scheduled bean exists (the outbox relay is conditional).
 */
@Configuration
@EnableScheduling
public class SchedulingConfig {
}
