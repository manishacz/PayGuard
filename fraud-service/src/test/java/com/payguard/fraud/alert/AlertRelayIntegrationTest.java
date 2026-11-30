package com.payguard.fraud.alert;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import com.payguard.fraud.alert.relay.AlertPublishException;
import com.payguard.fraud.alert.relay.AlertPublisher;
import com.payguard.fraud.alert.relay.AlertRelay;
import com.payguard.fraud.alert.relay.AlertRelayProperties;
import com.payguard.fraud.event.Topics;
import com.payguard.fraud.rules.RuleCode;
import com.payguard.fraud.rules.Severity;
import com.payguard.fraud.support.AbstractFraudIntegrationTest;
import com.payguard.fraud.support.KafkaTestSupport;
import com.payguard.fraud.support.SharedContainers;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.json.JsonParserFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionOperations;

/**
 * The alert relay against real PostgreSQL and Kafka (acceptance criterion F10).
 */
class AlertRelayIntegrationTest extends AbstractFraudIntegrationTest {

    @Autowired
    private AlertRelay relay;
    @Autowired
    private AlertPublisher publisher;
    @Autowired
    private AlertRelayProperties properties;
    @Autowired
    private FraudAlertRepository repository;
    @Autowired
    private TransactionOperations transactionOperations;
    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void publishLeftoversFromOtherTests() {
        // Other tests leave unpublished alerts behind; clear them so each test starts from an empty queue.
        drain(relay);
    }

    // F10
    @Test
    @Timeout(90)
    void unpublishedAlertsReachTheTopicOnceInOrderWithTheContractShapeAndAreMarkedPublished() {
        UUID account = UUID.randomUUID();
        FraudAlert velocity = save(account, RuleCode.VELOCITY, Severity.MEDIUM,
                "{\"count\":6,\"windowSeconds\":60,\"threshold\":5}");
        FraudAlert drain = save(account, RuleCode.RAPID_DRAIN, Severity.HIGH,
                "{\"amount\":9000,\"balanceBefore\":10000,\"percent\":90,\"thresholdPercent\":80}");
        FraudAlert structuring = save(account, RuleCode.STRUCTURING, Severity.HIGH,
                "{\"occurrences\":3,\"bandLow\":900000,\"bandHigh\":1000000,\"windowHours\":24}");

        drain(relay);

        List<ConsumerRecord<String, String>> records = readAlerts(account, 3);
        assertThat(records).extracting(record -> parse(record).get("ruleCode"))
                .containsExactly("VELOCITY", "RAPID_DRAIN", "STRUCTURING");
        assertThat(records).extracting(record -> KafkaTestSupport.header(record, Topics.HEADER_EVENT_ID))
                .containsExactly(velocity.getId().toString(), drain.getId().toString(), structuring.getId().toString());

        ConsumerRecord<String, String> first = records.get(0);
        Map<String, Object> body = parse(first);
        assertThat(first.key()).isEqualTo(account.toString());
        assertThat(KafkaTestSupport.header(first, Topics.HEADER_EVENT_TYPE)).isEqualTo("FRAUD_ALERT_RAISED");
        assertThat(KafkaTestSupport.header(first, Topics.HEADER_SCHEMA_VERSION)).isEqualTo("1");
        assertThat(first.headers().lastHeader("__TypeId__")).as("no Spring type-id header").isNull();
        assertThat(body.get("alertId")).isEqualTo(velocity.getId().toString());
        assertThat(body.get("sourceEventId")).isEqualTo(velocity.getSourceEventId().toString());
        assertThat(body.get("transferId")).isEqualTo(velocity.getTransferId().toString());
        assertThat(body.get("accountId")).isEqualTo(account.toString());
        assertThat(body.get("severity")).isEqualTo("MEDIUM");
        assertThat(body.get("occurredAt")).isNotNull();
        assertThat(body.get("raisedAt")).isNotNull();
        @SuppressWarnings("unchecked")
        Map<String, Object> details = (Map<String, Object>) body.get("details");
        assertThat(((Number) details.get("count")).longValue()).isEqualTo(6L);

        assertThat(publishedCount(account)).isEqualTo(3L);
        assertThat(relay.relayBatch()).as("nothing left to publish").isZero();
        assertThat(readAlerts(account, 3)).as("no duplicates after another poll").hasSize(3);
    }

    @Test
    @Timeout(90)
    void aBrokerOutageLeavesAlertsUnpublishedAndTheyAreDeliveredOnceItIsBack() {
        UUID account = UUID.randomUUID();
        save(account, RuleCode.VELOCITY, Severity.MEDIUM, "{\"count\":6,\"windowSeconds\":60,\"threshold\":5}");
        save(account, RuleCode.RAPID_DRAIN, Severity.HIGH, "{\"amount\":1,\"balanceBefore\":1,\"percent\":100,\"thresholdPercent\":80}");
        FlakyPublisher flaky = new FlakyPublisher(publisher);
        AlertRelay flakyRelay = new AlertRelay(repository, flaky, transactionOperations, properties);

        flaky.down.set(true);
        assertThat(flakyRelay.relayBatch()).isZero();
        assertThat(publishedCount(account)).isZero();

        flaky.down.set(false);
        drain(flakyRelay);

        assertThat(publishedCount(account)).isEqualTo(2L);
        assertThat(readAlerts(account, 2)).hasSize(2);
    }

    // ---------------------------------------------------------------- helpers

    private FraudAlert save(UUID account, RuleCode rule, Severity severity, String detailsJson) {
        return repository.saveAndFlush(new FraudAlert(UUID.randomUUID(), UUID.randomUUID(), account,
                rule, severity, detailsJson, Instant.parse("2026-01-01T00:00:50Z")));
    }

    private long publishedCount(UUID account) {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM fraud_alerts WHERE account_id = ? AND published AND published_at IS NOT NULL",
                Long.class, account);
        return count == null ? 0L : count;
    }

    private static List<ConsumerRecord<String, String>> readAlerts(UUID account, int expected) {
        return KafkaTestSupport.read(SharedContainers.kafka().getBootstrapServers(), Topics.FRAUD_ALERTS_RAISED,
                record -> account.toString().equals(record.key()), expected);
    }

    private static Map<String, Object> parse(ConsumerRecord<String, String> record) {
        return JsonParserFactory.getJsonParser().parseMap(record.value());
    }

    private static void drain(AlertRelay target) {
        while (target.relayBatch() > 0) {
            // keep going
        }
    }

    /** Behaves like the real publisher, except while {@code down} is set, when it fails like an unreachable broker. */
    private static final class FlakyPublisher implements AlertPublisher {

        private final AlertPublisher delegate;
        private final AtomicBoolean down = new AtomicBoolean(false);

        private FlakyPublisher(AlertPublisher delegate) {
            this.delegate = delegate;
        }

        @Override
        public void publish(FraudAlert alert) {
            if (down.get()) {
                throw new AlertPublishException("broker unreachable", new RuntimeException("simulated"));
            }
            delegate.publish(alert);
        }
    }
}
