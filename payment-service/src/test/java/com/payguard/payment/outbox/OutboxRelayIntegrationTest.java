package com.payguard.payment.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import com.payguard.payment.TestcontainersConfiguration;
import com.payguard.payment.outbox.relay.KafkaOutboxPublisher;
import com.payguard.payment.outbox.relay.OutboxPublishException;
import com.payguard.payment.outbox.relay.OutboxPublisher;
import com.payguard.payment.outbox.relay.OutboxRelay;
import com.payguard.payment.outbox.relay.OutboxRelayProperties;
import com.payguard.payment.support.TestDataFactory;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionOperations;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Relay behaviour against real PostgreSQL and a real Kafka broker (acceptance criteria R1-R6).
 * <p>
 * The scheduler is pushed an hour into the future so each test drives the relay by calling {@code relayBatch()}
 * itself; the production wiring (conditional beans, topic creation, producer settings) is still exercised.
 */
@SpringBootTest(properties = {
        "payguard.outbox.relay.enabled=true",
        "payguard.outbox.relay.initial-delay-ms=3600000",
        "payguard.outbox.relay.fixed-delay-ms=3600000"
})
@Import(TestcontainersConfiguration.class)
class OutboxRelayIntegrationTest {

    private static final String TOPIC = "payments.transfers.completed";
    private static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:4.3.0"));
    private static final AtomicLong CREATED_AT_MILLIS =
            new AtomicLong(Instant.parse("2026-01-01T00:00:00Z").toEpochMilli());

    static {
        KAFKA.start();
    }

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @Autowired
    private OutboxRelay relay;
    @Autowired
    private OutboxPublisher publisher;
    @Autowired
    private OutboxRelayProperties properties;
    @Autowired
    private OutboxRepository repository;
    @Autowired
    private TransactionOperations transactionOperations;
    @Autowired
    private JdbcTemplate jdbcTemplate;

    private TestDataFactory data;

    @BeforeEach
    void setUp() {
        data = new TestDataFactory(jdbcTemplate);
        data.reset();
    }

    @Test
    void productionWiringCreatesTheTopicAndTheKafkaPublisher() throws Exception {
        assertThat(publisher).isInstanceOf(KafkaOutboxPublisher.class);

        try (AdminClient admin = AdminClient.create(
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            int partitions = admin.describeTopics(List.of(TOPIC)).allTopicNames()
                    .get(15, TimeUnit.SECONDS).get(TOPIC).partitions().size();
            assertThat(partitions).isEqualTo(properties.partitions()).isEqualTo(3);
        }
    }

    // R1
    @Test
    @Timeout(90)
    void publishesInCreatedOrderPerKeyWithHeadersAndMarksRowsPublished() {
        String keyA = UUID.randomUUID().toString();
        String keyB = UUID.randomUUID().toString();
        List<UUID> idsA = seedEvents(keyA, 5);
        List<UUID> idsB = seedEvents(keyB, 5);

        drain(relay);

        assertThat(countUnpublished()).isZero();
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE published AND published_at IS NOT NULL", Long.class))
                .isEqualTo(10L);

        List<ConsumerRecord<String, String>> records = readTopic(union(idsA, idsB), 10);
        assertThat(eventIdsForKey(records, keyA)).containsExactlyElementsOf(toStrings(idsA));
        assertThat(eventIdsForKey(records, keyB)).containsExactlyElementsOf(toStrings(idsB));

        ConsumerRecord<String, String> sample = records.get(0);
        assertThat(header(sample, KafkaOutboxPublisher.HEADER_EVENT_TYPE)).isEqualTo("TRANSFER_COMPLETED");
        assertThat(header(sample, KafkaOutboxPublisher.HEADER_SCHEMA_VERSION)).isEqualTo("1");
        assertThat(sample.headers().lastHeader("__TypeId__")).as("no Spring type-id header").isNull();
        assertThat(sample.value()).contains("\"fromAccountId\":\"" + sample.key() + "\"");
    }

    // R2
    @Test
    @Timeout(90)
    void brokerFailureLeavesRowsUnpublishedAndPublishingResumesWithoutLoss() {
        FlakyPublisher flaky = new FlakyPublisher(publisher);
        OutboxRelay flakyRelay = new OutboxRelay(repository, flaky, transactionOperations, properties);
        List<UUID> ids = seedEvents(UUID.randomUUID().toString(), 4);

        flaky.down.set(true);
        assertThat(flakyRelay.relayBatch()).isZero();
        assertThat(countUnpublished()).isEqualTo(4L);
        assertThat(readTopic(new HashSet<>(toStrings(ids)), 0)).isEmpty();

        flaky.down.set(false);
        drain(flakyRelay);

        assertThat(countUnpublished()).isZero();
        assertThat(readTopic(new HashSet<>(toStrings(ids)), 4)).hasSize(4);
    }

    // R3
    @Test
    @Timeout(90)
    void failureAfterTheAckButBeforeTheCommitRepublishesAsADuplicateNeverADrop() {
        List<UUID> ids = seedEvents(UUID.randomUUID().toString(), 3);

        // Simulates a crash between the broker ack and the database commit: the work is rolled back after it ran.
        TransactionOperations rollbackAfterwards = new TransactionOperations() {
            @Override
            public <T> T execute(TransactionCallback<T> action) {
                return transactionOperations.execute(status -> {
                    T result = action.doInTransaction(status);
                    status.setRollbackOnly();
                    return result;
                });
            }
        };
        OutboxRelay crashingRelay = new OutboxRelay(repository, publisher, rollbackAfterwards, properties);

        crashingRelay.relayBatch();
        assertThat(countUnpublished()).as("commit never happened").isEqualTo(3L);

        drain(relay);

        assertThat(countUnpublished()).isZero();
        List<ConsumerRecord<String, String>> records = readTopic(new HashSet<>(toStrings(ids)), 6);
        assertThat(records).hasSize(6);
        for (UUID id : ids) {
            assertThat(records.stream().filter(r -> header(r, KafkaOutboxPublisher.HEADER_EVENT_ID).equals(id.toString())))
                    .as("event %s delivered twice", id).hasSize(2);
        }
    }

    // R4
    @Test
    @Timeout(90)
    void twoRelaysNeverPublishTheSameEventTwice() throws Exception {
        seedEvents(UUID.randomUUID().toString(), 20);
        RecordingSlowPublisher recording = new RecordingSlowPublisher();
        OutboxRelayProperties smallBatches = new OutboxRelayProperties(
                true, TOPIC, 3, (short) 1, 5, 0, 0, 8_000, 10_000);
        OutboxRelay relayA = new OutboxRelay(repository, recording, transactionOperations, smallBatches);
        OutboxRelay relayB = new OutboxRelay(repository, recording, transactionOperations, smallBatches);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<?> a = pool.submit(() -> drain(relayA));
            Future<?> b = pool.submit(() -> drain(relayB));
            a.get(60, TimeUnit.SECONDS);
            b.get(60, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        List<UUID> published = List.copyOf(recording.published);
        assertThat(published).hasSize(20);
        assertThat(new HashSet<>(published)).as("no event published twice").hasSize(20);
        assertThat(countUnpublished()).isZero();
    }

    // R5
    @Test
    @Timeout(90)
    void aFailureMidBatchPublishesOnlyTheAckedPrefixAndKeepsOrderOnRetry() {
        String key = UUID.randomUUID().toString();
        List<UUID> ids = seedEvents(key, 5);
        FailOnNthPublisher failThird = new FailOnNthPublisher(publisher, 3);
        OutboxRelay relayWithFailure = new OutboxRelay(repository, failThird, transactionOperations, properties);

        assertThat(relayWithFailure.relayBatch()).isEqualTo(2);
        assertThat(countUnpublished()).isEqualTo(3L);
        assertThat(jdbcTemplate.queryForList(
                "SELECT id::text FROM outbox_events WHERE published ORDER BY created_at, id", String.class))
                .containsExactlyElementsOf(toStrings(ids.subList(0, 2)));

        assertThat(relayWithFailure.relayBatch()).isEqualTo(3);

        assertThat(countUnpublished()).isZero();
        List<ConsumerRecord<String, String>> records = readTopic(new HashSet<>(toStrings(ids)), 5);
        assertThat(eventIdsForKey(records, key)).containsExactlyElementsOf(toStrings(ids));
    }

    // R6
    @Test
    void v2MigrationBackfillsPartitionKeyAndPublishedAtForLegacyRows() throws Exception {
        String v1 = new ClassPathResource("db/migration/V1__init_ledger.sql").getContentAsString(StandardCharsets.UTF_8);
        String v2 = new ClassPathResource("db/migration/V2__outbox_relay_columns.sql").getContentAsString(StandardCharsets.UTF_8);
        String legacyRows = """
                INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload, published) VALUES
                  ('aaaaaaaa-0000-0000-0000-000000000001', 'TRANSFER', 'bbbbbbbb-0000-0000-0000-000000000001',
                   'TRANSFER_COMPLETED', '{"fromAccountId":"11111111-1111-1111-1111-111111111111"}', TRUE),
                  ('aaaaaaaa-0000-0000-0000-000000000002', 'TRANSFER', 'bbbbbbbb-0000-0000-0000-000000000002',
                   'TRANSFER_COMPLETED', '{"fromAccountId":"22222222-2222-2222-2222-222222222222"}', FALSE);
                """;

        jdbcTemplate.execute("DROP SCHEMA IF EXISTS r6_backfill CASCADE");
        try {
            // Phase 1 schema, legacy data, then V2 - all inside a throw-away schema so the real tables are untouched.
            transactionOperations.executeWithoutResult(status -> jdbcTemplate.execute(
                    "CREATE SCHEMA r6_backfill; SET LOCAL search_path TO r6_backfill;\n"
                            + v1 + "\n" + legacyRows + "\n" + v2));

            Map<String, Object> published = jdbcTemplate.queryForMap(
                    "SELECT partition_key, published_at IS NOT NULL AS has_published_at "
                            + "FROM r6_backfill.outbox_events WHERE id = 'aaaaaaaa-0000-0000-0000-000000000001'");
            assertThat(published.get("partition_key")).isEqualTo("11111111-1111-1111-1111-111111111111");
            assertThat(published.get("has_published_at")).isEqualTo(true);

            Map<String, Object> unpublished = jdbcTemplate.queryForMap(
                    "SELECT partition_key, published_at IS NOT NULL AS has_published_at "
                            + "FROM r6_backfill.outbox_events WHERE id = 'aaaaaaaa-0000-0000-0000-000000000002'");
            assertThat(unpublished.get("partition_key")).isEqualTo("22222222-2222-2222-2222-222222222222");
            assertThat(unpublished.get("has_published_at")).isEqualTo(false);
        } finally {
            jdbcTemplate.execute("DROP SCHEMA IF EXISTS r6_backfill CASCADE");
        }
    }

    // ---------------------------------------------------------------- helpers

    private List<UUID> seedEvents(String partitionKey, int count) {
        List<UUID> ids = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            UUID id = UUID.randomUUID();
            UUID transferId = UUID.randomUUID();
            String payload = ("{\"transferId\":\"%s\",\"fromAccountId\":\"%s\",\"toAccountId\":\"%s\","
                    + "\"amount\":%d,\"currency\":\"INR\",\"fromBalanceAfter\":1000,\"toBalanceAfter\":2000,"
                    + "\"occurredAt\":\"2026-01-01T00:00:00Z\"}")
                    .formatted(transferId, partitionKey, UUID.randomUUID(), 100 + i);
            Instant createdAt = Instant.ofEpochMilli(CREATED_AT_MILLIS.incrementAndGet());
            jdbcTemplate.update("INSERT INTO outbox_events "
                            + "(id, aggregate_type, aggregate_id, event_type, partition_key, payload, created_at) "
                            + "VALUES (?, 'TRANSFER', ?, 'TRANSFER_COMPLETED', ?, ?, ?)",
                    id, transferId, partitionKey, payload, Timestamp.from(createdAt));
            ids.add(id);
        }
        return ids;
    }

    private long countUnpublished() {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE published = FALSE", Long.class);
        return count == null ? 0L : count;
    }

    /** Runs the relay until a poll publishes nothing. */
    private static void drain(OutboxRelay target) {
        while (target.relayBatch() > 0) {
            // keep going
        }
    }

    /**
     * Reads the whole topic from the beginning and returns the records whose eventId header is in {@code wanted}.
     * Waits until {@code expected} records were seen, then keeps listening briefly to catch unexpected extras.
     */
    private static List<ConsumerRecord<String, String>> readTopic(Set<String> wanted, int expected) {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "outbox-test-" + UUID.randomUUID(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        List<ConsumerRecord<String, String>> found = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(config)) {
            List<TopicPartition> partitions = consumer.partitionsFor(TOPIC).stream()
                    .map(info -> new TopicPartition(TOPIC, info.partition()))
                    .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);

            long giveUpAt = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            long quietUntil = expected == 0 ? System.nanoTime() + Duration.ofSeconds(2).toNanos() : Long.MAX_VALUE;
            while (System.nanoTime() < giveUpAt && System.nanoTime() < quietUntil) {
                ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(300));
                for (ConsumerRecord<String, String> record : polled) {
                    Header eventId = record.headers().lastHeader(KafkaOutboxPublisher.HEADER_EVENT_ID);
                    if (eventId != null && wanted.contains(new String(eventId.value(), StandardCharsets.UTF_8))) {
                        found.add(record);
                    }
                }
                if (found.size() >= expected && quietUntil == Long.MAX_VALUE) {
                    quietUntil = System.nanoTime() + Duration.ofSeconds(2).toNanos();
                }
            }
        }
        return found;
    }

    private static List<String> eventIdsForKey(List<ConsumerRecord<String, String>> records, String key) {
        return records.stream()
                .filter(record -> key.equals(record.key()))
                .map(record -> header(record, KafkaOutboxPublisher.HEADER_EVENT_ID))
                .toList();
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private static List<String> toStrings(List<UUID> ids) {
        return ids.stream().map(UUID::toString).toList();
    }

    @SafeVarargs
    private static Set<String> union(List<UUID>... lists) {
        Set<String> all = new HashSet<>();
        for (List<UUID> list : lists) {
            all.addAll(toStrings(list));
        }
        return all;
    }

    /** Behaves like the real publisher, except while {@code down} is set, when it fails like an unreachable broker. */
    private static final class FlakyPublisher implements OutboxPublisher {

        private final OutboxPublisher delegate;
        private final AtomicBoolean down = new AtomicBoolean(false);

        private FlakyPublisher(OutboxPublisher delegate) {
            this.delegate = delegate;
        }

        @Override
        public void publish(OutboxEvent event) {
            if (down.get()) {
                throw new OutboxPublishException("broker unreachable", new RuntimeException("simulated"));
            }
            delegate.publish(event);
        }
    }

    /** Fails exactly once, on the Nth call, then behaves normally. */
    private static final class FailOnNthPublisher implements OutboxPublisher {

        private final OutboxPublisher delegate;
        private final int failingCall;
        private final AtomicInteger calls = new AtomicInteger();

        private FailOnNthPublisher(OutboxPublisher delegate, int failingCall) {
            this.delegate = delegate;
            this.failingCall = failingCall;
        }

        @Override
        public void publish(OutboxEvent event) {
            if (calls.incrementAndGet() == failingCall) {
                throw new OutboxPublishException("simulated failure", new RuntimeException("simulated"));
            }
            delegate.publish(event);
        }
    }

    /** Records every event it is asked to publish and is slow enough for two relays to overlap. */
    private static final class RecordingSlowPublisher implements OutboxPublisher {

        private final ConcurrentLinkedQueue<UUID> published = new ConcurrentLinkedQueue<>();

        @Override
        public void publish(OutboxEvent event) {
            try {
                Thread.sleep(40);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new OutboxPublishException("interrupted", e);
            }
            published.add(event.getId());
        }
    }
}
