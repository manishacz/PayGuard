package com.payguard.fraud.support;

import com.payguard.fraud.event.Topics;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Shared configuration for every test that needs the full application: real PostgreSQL, Kafka and Redis.
 * <p>
 * All subclasses use identical settings, so Spring builds one application context and every test shares the same
 * containers. The alert relay's scheduler is pushed an hour away so tests drive it by hand; consumer back-off is
 * shortened so the Redis-outage test recovers quickly.
 */
@SpringBootTest(properties = {
        "payguard.fraud.alert-relay.initial-delay-ms=3600000",
        "payguard.fraud.alert-relay.fixed-delay-ms=3600000",
        "payguard.fraud.consumer.transient-backoff-initial-ms=500",
        "payguard.fraud.consumer.transient-backoff-max-ms=2000",
        "payguard.fraud.consumer.other-retry-interval-ms=200"
})
public abstract class AbstractFraudIntegrationTest {

    @DynamicPropertySource
    static void infrastructure(DynamicPropertyRegistry registry) {
        var postgres = SharedContainers.postgres();
        var kafka = SharedContainers.kafka();
        var redis = SharedContainers.redis();

        // The source topic belongs to payment-service in production; in tests it must exist before the listener starts.
        KafkaTestSupport.createTopicIfMissing(kafka.getBootstrapServers(), Topics.TRANSFERS_COMPLETED, 3);

        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }
}
