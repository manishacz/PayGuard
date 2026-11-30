package com.payguard.payment.common.config;

import com.payguard.payment.outbox.relay.OutboxRelayProperties;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Kafka wiring for the outbox relay. Active only when the relay is enabled, so Phase 1 tests (which switch the
 * relay off) never try to reach a broker. The producer owns its topic (ADR-0006): the broker has topic
 * auto-creation disabled, so payment-service creates {@code payments.transfers.completed} itself.
 */
@Configuration
@ConditionalOnProperty(prefix = "payguard.outbox.relay", name = "enabled", havingValue = "true")
@EnableConfigurationProperties(OutboxRelayProperties.class)
public class KafkaConfig {

    @Bean
    public NewTopic transfersCompletedTopic(OutboxRelayProperties properties) {
        return TopicBuilder.name(properties.topic())
                .partitions(properties.partitions())
                .replicas(properties.replicas())
                .build();
    }
}
