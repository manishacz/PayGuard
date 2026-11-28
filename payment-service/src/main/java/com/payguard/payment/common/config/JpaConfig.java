package com.payguard.payment.common.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.data.jpa.repository.config.EnableJpaAuditing;

/**
 * Enables Spring Data JPA auditing so entities can use {@code @CreatedDate}.
 */
@Configuration
@EnableJpaAuditing
public class JpaConfig {
}
