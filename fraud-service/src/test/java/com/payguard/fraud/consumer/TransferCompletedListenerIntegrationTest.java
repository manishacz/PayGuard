package com.payguard.fraud.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.payguard.fraud.event.Topics;
import com.payguard.fraud.support.AbstractFraudIntegrationTest;
import com.payguard.fraud.support.Await;
import com.payguard.fraud.support.KafkaTestSupport;
import com.payguard.fraud.support.SharedContainers;
import com.payguard.fraud.support.TestEvents;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.json.JsonParserFactory;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * The consumer, the rules and the database against real PostgreSQL, Kafka and Redis (acceptance criteria F1-F9).
 * <p>
 * Every test uses its own account id, so tests never see each other's Redis windows or alerts even though they
 * share containers and one application context. Event times are fixed instants, never the wall clock.
 */
class TransferCompletedListenerIntegrationTest extends AbstractFraudIntegrationTest {

    private static final Duration PROCESSING_TIMEOUT = Duration.ofSeconds(45);
    private static final long SMALL = 100;
    private static final long BIG_BALANCE = 5_000_000;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    // F1
    @Test
    @Timeout(120)
    void aDuplicateDeliveryIsProcessedOnceAndRaisesOneAlert() {
        UUID account = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID marker = UUID.randomUUID();
        String drain = transferJson(account, 9_000, 1_000, TestEvents.T0);

        send(eventId, account, drain);
        send(eventId, account, drain);                       // the relay's at-least-once duplicate
        sendTransfer(marker, account, SMALL, BIG_BALANCE, TestEvents.T0.plusSeconds(1)); // same partition: proves both were consumed

        awaitProcessed(List.of(eventId, marker));

        assertThat(processedCount(List.of(eventId))).isEqualTo(1);
        List<Map<String, Object>> alerts = alertsFor(account);
        assertThat(alerts).hasSize(1);
        assertThat(alerts.get(0).get("rule_code")).isEqualTo("RAPID_DRAIN");
    }

    // F2
    @Test
    @Timeout(120)
    void fiveTransfersInSixtySecondsRaiseNothingAndTheSixthRaisesOneVelocityAlert() {
        UUID account = UUID.randomUUID();
        List<UUID> firstFive = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            firstFive.add(sendTransfer(account, SMALL, BIG_BALANCE, TestEvents.T0.plusSeconds(10L * i)));
        }
        awaitProcessed(firstFive);
        assertThat(alertsFor(account)).isEmpty();

        UUID sixth = sendTransfer(account, SMALL, BIG_BALANCE, TestEvents.T0.plusSeconds(50));
        awaitProcessed(List.of(sixth));

        List<Map<String, Object>> alerts = alertsFor(account);
        assertThat(alerts).hasSize(1);
        assertThat(alerts.get(0).get("rule_code")).isEqualTo("VELOCITY");
        assertThat(alerts.get(0).get("severity")).isEqualTo("MEDIUM");
        assertThat(alerts.get(0).get("source_event_id")).isEqualTo(sixth);
        assertThat(detail(alerts.get(0), "count")).isEqualTo(6L);
    }

    // F3
    @Test
    @Timeout(120)
    void sixTransfersMoreThanAWindowApartRaiseNothingEvenWhenDeliveredInstantly() {
        UUID account = UUID.randomUUID();
        List<UUID> ids = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            ids.add(sendTransfer(account, SMALL, BIG_BALANCE, TestEvents.T0.plusSeconds(70L * i)));
        }

        awaitProcessed(ids);

        assertThat(alertsFor(account)).isEmpty();
    }

    // F4
    @Test
    @Timeout(120)
    void outOfOrderDeliveryStillDetectsTheBurstExactlyOnce() {
        UUID account = UUID.randomUUID();
        List<UUID> ids = new ArrayList<>();
        for (int i = 5; i >= 0; i--) {            // newest first
            ids.add(sendTransfer(account, SMALL, BIG_BALANCE, TestEvents.T0.plusSeconds(10L * i)));
        }

        awaitProcessed(ids);

        List<Map<String, Object>> alerts = alertsFor(account);
        assertThat(alerts).hasSize(1);
        assertThat(alerts.get(0).get("rule_code")).isEqualTo("VELOCITY");
    }

    // F5
    @Test
    @Timeout(120)
    void aTransferOfEightyPercentIsFlaggedAndSeventyNinePointNinePercentIsNot() {
        UUID flagged = UUID.randomUUID();
        UUID notFlagged = UUID.randomUUID();
        UUID e1 = sendTransfer(flagged, 8_000, 2_000, TestEvents.T0);        // 8,000 of 10,000
        UUID e2 = sendTransfer(notFlagged, 7_999, 2_001, TestEvents.T0);     // 7,999 of 10,000

        awaitProcessed(List.of(e1, e2));

        List<Map<String, Object>> alerts = alertsFor(flagged);
        assertThat(alerts).hasSize(1);
        assertThat(alerts.get(0).get("rule_code")).isEqualTo("RAPID_DRAIN");
        assertThat(alerts.get(0).get("severity")).isEqualTo("HIGH");
        assertThat(alertsFor(notFlagged)).isEmpty();
    }

    // F6
    @Test
    @Timeout(120)
    void threeInBandTransfersInADayRaiseStructuringAndTwoDoNot() {
        UUID three = UUID.randomUUID();
        UUID two = UUID.randomUUID();
        List<UUID> ids = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            ids.add(sendTransfer(three, 950_000, 50_000_000, TestEvents.T0.plus(Duration.ofHours(i))));
        }
        for (int i = 0; i < 2; i++) {
            ids.add(sendTransfer(two, 950_000, 50_000_000, TestEvents.T0.plus(Duration.ofHours(i))));
        }

        awaitProcessed(ids);

        List<Map<String, Object>> alerts = alertsFor(three);
        assertThat(alerts).hasSize(1);
        assertThat(alerts.get(0).get("rule_code")).isEqualTo("STRUCTURING");
        assertThat(detail(alerts.get(0), "occurrences")).isEqualTo(3L);
        assertThat(alertsFor(two)).isEmpty();
    }

    // F7
    @Test
    @Timeout(120)
    void aBurstOfTwentyQualifyingEventsYieldsOneAlertPerRule() {
        UUID fast = UUID.randomUUID();
        UUID draining = UUID.randomUUID();
        List<UUID> ids = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            ids.add(sendTransfer(fast, SMALL, BIG_BALANCE, TestEvents.T0.plusSeconds(i)));
            ids.add(sendTransfer(draining, 9_000, 1_000, TestEvents.T0.plusSeconds(i)));
        }

        awaitProcessed(ids);

        assertThat(alertCodes(fast)).containsExactly("VELOCITY");
        assertThat(alertCodes(draining)).containsExactlyInAnyOrder("RAPID_DRAIN", "VELOCITY");
    }

    // F8
    @Test
    @Timeout(120)
    void poisonRecordsGoStraightToTheDeadLetterTopicAndNeverBlockTheStream() {
        UUID account = UUID.randomUUID();
        String bootstrap = SharedContainers.kafka().getBootstrapServers();
        String malformed = "{ this is not json";
        String headerless = transferJson(account, SMALL, BIG_BALANCE, TestEvents.T0);

        KafkaTestSupport.send(bootstrap, Topics.TRANSFERS_COMPLETED, account.toString(), malformed, UUID.randomUUID());
        KafkaTestSupport.send(bootstrap, Topics.TRANSFERS_COMPLETED, account.toString(), headerless, null);
        UUID good = sendTransfer(account, SMALL, BIG_BALANCE, TestEvents.T0.plusSeconds(5));

        awaitProcessed(List.of(good));   // processed after the poison: the partition was not blocked

        List<ConsumerRecord<String, String>> deadLetters = KafkaTestSupport.read(
                bootstrap, Topics.TRANSFERS_COMPLETED_DLT, record -> account.toString().equals(record.key()), 2);
        assertThat(deadLetters).hasSize(2);
        assertThat(deadLetters).extracting(ConsumerRecord::value).containsExactlyInAnyOrder(malformed, headerless);
        assertThat(deadLetters).allSatisfy(record -> assertThat(KafkaTestSupport.header(record, "kafka_dlt-original-topic"))
                .isEqualTo(Topics.TRANSFERS_COMPLETED));
    }

    // F9
    @Test
    @Timeout(180)
    void aRedisOutageStallsTheConsumerThenItCatchesUpWithNothingLostOrDuplicated() {
        UUID account = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        var redis = SharedContainers.redis();
        var docker = redis.getDockerClient();
        String containerId = redis.getContainerId();

        docker.pauseContainerCmd(containerId).exec();
        try {
            send(eventId, account, transferJson(account, 9_000, 1_000, TestEvents.T0));
            Await.sleep(6_000);   // several failed attempts: each waits for the 2 s Redis timeout, then backs off

            assertThat(processedCount(List.of(eventId))).as("not processed while Redis is down").isZero();
            assertThat(alertsFor(account)).isEmpty();
        } finally {
            docker.unpauseContainerCmd(containerId).exec();
        }

        awaitProcessed(List.of(eventId));

        assertThat(processedCount(List.of(eventId))).isEqualTo(1);
        List<Map<String, Object>> alerts = alertsFor(account);
        assertThat(alerts).hasSize(1);
        assertThat(alerts.get(0).get("rule_code")).isEqualTo("RAPID_DRAIN");
    }

    // ---------------------------------------------------------------- helpers

    private UUID sendTransfer(UUID account, long amount, long balanceAfter, Instant occurredAt) {
        UUID eventId = UUID.randomUUID();
        sendTransfer(eventId, account, amount, balanceAfter, occurredAt);
        return eventId;
    }

    private void sendTransfer(UUID eventId, UUID account, long amount, long balanceAfter, Instant occurredAt) {
        send(eventId, account, transferJson(account, amount, balanceAfter, occurredAt));
    }

    private static String transferJson(UUID account, long amount, long balanceAfter, Instant occurredAt) {
        return TestEvents.transferJson(UUID.randomUUID(), account, UUID.randomUUID(), amount, balanceAfter, occurredAt);
    }

    private static void send(UUID eventId, UUID account, String json) {
        KafkaTestSupport.send(SharedContainers.kafka().getBootstrapServers(), Topics.TRANSFERS_COMPLETED,
                account.toString(), json, eventId);
    }

    private void awaitProcessed(Collection<UUID> eventIds) {
        Await.until("all " + eventIds.size() + " events recorded in processed_events", PROCESSING_TIMEOUT,
                () -> processedCount(eventIds) == eventIds.size());
    }

    private long processedCount(Collection<UUID> eventIds) {
        String placeholders = String.join(",", Collections.nCopies(eventIds.size(), "?"));
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM processed_events WHERE event_id IN (" + placeholders + ")",
                Long.class, eventIds.toArray());
        return count == null ? 0L : count;
    }

    private List<Map<String, Object>> alertsFor(UUID account) {
        return jdbcTemplate.queryForList(
                "SELECT rule_code, severity, details, source_event_id FROM fraud_alerts "
                        + "WHERE account_id = ? ORDER BY created_at, id", account);
    }

    private List<String> alertCodes(UUID account) {
        return alertsFor(account).stream().map(row -> (String) row.get("rule_code")).toList();
    }

    private static Long detail(Map<String, Object> alertRow, String field) {
        Map<String, Object> details = JsonParserFactory.getJsonParser().parseMap((String) alertRow.get("details"));
        return ((Number) details.get(field)).longValue();
    }
}
