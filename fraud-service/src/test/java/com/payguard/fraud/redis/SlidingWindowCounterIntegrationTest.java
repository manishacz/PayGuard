package com.payguard.fraud.redis;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.payguard.fraud.config.RedisConfig;
import com.payguard.fraud.support.RedisTestSupport;
import com.payguard.fraud.support.TestEvents;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * The Lua sliding window against a real Redis. Window semantics: a window is half-open, [a, a + 60 s), anchored at
 * an event; the returned count is the largest number of events in any window that contains the new event.
 */
class SlidingWindowCounterIntegrationTest {

    private static final Duration WINDOW = Duration.ofSeconds(60);
    private static final long WINDOW_MS = WINDOW.toMillis();
    private static final Instant T0 = TestEvents.T0;

    private static StringRedisTemplate redis;
    private static SlidingWindowCounter counter;

    @BeforeAll
    static void connect() {
        redis = RedisTestSupport.template();
        counter = new SlidingWindowCounter(redis, RedisConfig.slidingWindowScript());
    }

    @Test
    void fiveTransfersInTheWindowCountFiveAndTheSixthCountsSix() {
        String key = newKey();
        long fifth = 0;
        for (int i = 0; i < 5; i++) {
            fifth = counter.record(key, UUID.randomUUID(), T0.plusSeconds(10L * i), WINDOW);
        }
        long sixth = counter.record(key, UUID.randomUUID(), T0.plusSeconds(50), WINDOW);

        assertThat(fifth).isEqualTo(5);
        assertThat(sixth).isEqualTo(6);
    }

    @Test
    void transfersMoreThanAWindowApartNeverAccumulate() {
        String key = newKey();
        long max = 0;
        for (int i = 0; i < 6; i++) {
            max = Math.max(max, counter.record(key, UUID.randomUUID(), T0.plusSeconds(70L * i), WINDOW));
        }

        assertThat(max).isEqualTo(1);
    }

    @Test
    void theWindowIsHalfOpen() {
        String exactlyOneWindowApart = newKey();
        counter.record(exactlyOneWindowApart, UUID.randomUUID(), T0, WINDOW);
        assertThat(counter.record(exactlyOneWindowApart, UUID.randomUUID(), T0.plusMillis(WINDOW_MS), WINDOW))
                .isEqualTo(1);

        String justInside = newKey();
        counter.record(justInside, UUID.randomUUID(), T0, WINDOW);
        assertThat(counter.record(justInside, UUID.randomUUID(), T0.plusMillis(WINDOW_MS - 1), WINDOW))
                .isEqualTo(2);
    }

    @Test
    void redeliveringTheSameEventNeverDoubleCounts() {
        String key = newKey();
        List<UUID> ids = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            UUID id = UUID.randomUUID();
            ids.add(id);
            counter.record(key, id, T0.plusSeconds(i), WINDOW);
        }

        long again = counter.record(key, ids.get(3), T0.plusSeconds(3), WINDOW);
        long andAgain = counter.record(key, ids.get(3), T0.plusSeconds(3), WINDOW);

        assertThat(again).isEqualTo(4);
        assertThat(andAgain).isEqualTo(4);
        assertThat(redis.opsForZSet().zCard(key)).isEqualTo(4L);
    }

    @Test
    void aBurstIsDetectedEvenWhenItsEventsArriveNewestFirst() {
        String key = newKey();
        long last = 0;
        for (int i = 5; i >= 0; i--) {
            last = counter.record(key, UUID.randomUUID(), T0.plusSeconds(10L * i), WINDOW);
        }

        assertThat(last).isEqualTo(6);
    }

    @Test
    void aVeryLateEventIsNotMergedWithADistantNewerOne() {
        String key = newKey();
        counter.record(key, UUID.randomUUID(), T0.plusSeconds(600), WINDOW);

        long late = counter.record(key, UUID.randomUUID(), T0, WINDOW);

        assertThat(late).isEqualTo(1);
    }

    @Test
    void theKeyExpiresAndTheSetStaysBounded() {
        String key = newKey();
        for (int i = 0; i < 200; i++) {
            counter.record(key, UUID.randomUUID(), T0.plusSeconds(30L * i), WINDOW);
        }

        Long ttl = redis.getExpire(key, TimeUnit.MILLISECONDS);
        assertThat(ttl).isNotNull().isPositive().isLessThanOrEqualTo(2 * WINDOW_MS);
        assertThat(redis.opsForZSet().zCard(key)).as("retention keeps about two windows").isLessThanOrEqualTo(5L);
    }

    @Test
    void matchesABruteForceOracleForRandomEventsInRandomArrivalOrder() {
        Random random = new Random(42);
        int insertions = 0;
        for (int trial = 0; trial < 300; trial++) {
            int events = 1 + random.nextInt(14);
            List<Long> times = new ArrayList<>();
            for (int i = 0; i < events; i++) {
                times.add(random.nextInt((int) (1.9 * WINDOW_MS)) + 0L);
            }
            List<Integer> arrival = new ArrayList<>();
            for (int i = 0; i < events; i++) {
                arrival.add(i);
            }
            Collections.shuffle(arrival, random);

            String key = newKey();
            List<Long> inserted = new ArrayList<>();
            for (int index : arrival) {
                long time = times.get(index);
                long actual = counter.record(key, UUID.randomUUID(), T0.plusMillis(time), WINDOW);
                inserted.add(time);
                assertThat(actual)
                        .as("trial %d, event at %d ms, inserted so far %s", trial, time, inserted)
                        .isEqualTo(oracle(inserted, time));
                insertions++;
            }
        }
        assertThat(insertions).isGreaterThan(1_000);
    }

    @Test
    void everyArrivalOrderOfTheSameEventsDetectsTheSamePeak() {
        Random random = new Random(7);
        for (int trial = 0; trial < 100; trial++) {
            int events = 2 + random.nextInt(9);
            List<Long> times = new ArrayList<>();
            for (int i = 0; i < events; i++) {
                times.add(random.nextInt((int) (1.5 * WINDOW_MS)) + 0L);
            }
            long truePeak = times.stream().mapToLong(t -> oracle(times, t)).max().orElseThrow();

            for (int attempt = 0; attempt < 3; attempt++) {
                List<Long> shuffled = new ArrayList<>(times);
                Collections.shuffle(shuffled, random);
                String key = newKey();
                long seenPeak = 0;
                for (long time : shuffled) {
                    seenPeak = Math.max(seenPeak,
                            counter.record(key, UUID.randomUUID(), T0.plusMillis(time), WINDOW));
                }
                assertThat(seenPeak).as("trial %d attempt %d", trial, attempt).isEqualTo(truePeak);
            }
        }
    }

    /** Brute force: largest number of events inside any [a, a + window) anchored at an event a that contains {@code t}. */
    private static long oracle(List<Long> times, long t) {
        long best = 1;
        for (long anchor : times) {
            if (anchor <= t && t < anchor + WINDOW_MS) {
                long count = times.stream().filter(e -> e >= anchor && e < anchor + WINDOW_MS).count();
                best = Math.max(best, count);
            }
        }
        return best;
    }

    private static String newKey() {
        return "test:window:" + UUID.randomUUID();
    }
}
