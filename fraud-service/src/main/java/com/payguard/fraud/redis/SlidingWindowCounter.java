package com.payguard.fraud.redis;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

/**
 * Event-time sliding windows in Redis. One atomic Lua script ({@code scripts/sliding_window.lua}) adds the event,
 * prunes, and counts, so concurrent consumers can never race between pruning and evaluating.
 */
@Component
public class SlidingWindowCounter {

    private final StringRedisTemplate redis;
    private final RedisScript<Long> script;

    public SlidingWindowCounter(StringRedisTemplate redis, RedisScript<Long> slidingWindowScript) {
        this.redis = redis;
        this.script = slidingWindowScript;
    }

    /**
     * Records an event and returns the largest number of events that fit in any window of length {@code window}
     * containing it. Re-recording the same {@code memberId} never double counts.
     *
     * @param eventTime the event's own time (never the consumer clock)
     */
    public long record(String key, UUID memberId, Instant eventTime, Duration window) {
        long windowMillis = window.toMillis();
        long ttlMillis = Math.multiplyExact(windowMillis, 2L);
        Long count = redis.execute(script, List.of(key),
                Long.toString(eventTime.toEpochMilli()),
                memberId.toString(),
                Long.toString(windowMillis),
                Long.toString(ttlMillis));
        return count == null ? 1L : count;
    }
}
