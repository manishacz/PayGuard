package com.payguard.fraud.redis;

import java.time.Duration;
import java.util.UUID;

import com.payguard.fraud.rules.RuleCode;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/**
 * Suppresses repeat alerts: after a rule alerts for an account, further hits are ignored for the cooldown, so a
 * burst yields one alert instead of one per transfer.
 * <p>
 * The key stores the event id that took the cooldown. If that event is redelivered after a failed transaction it
 * recognises itself as the owner and is allowed through, so a rollback can never swallow an alert.
 */
@Component
public class CooldownGate {

    private final StringRedisTemplate redis;

    public CooldownGate(StringRedisTemplate redis) {
        this.redis = redis;
    }

    /**
     * @return true if this event may raise the alert (it took the cooldown, or already owns it)
     */
    public boolean tryAcquire(RuleCode rule, UUID accountId, UUID eventId, Duration cooldown) {
        String key = "fraud:cooldown:" + rule.name() + ":" + accountId;
        String owner = eventId.toString();
        if (Boolean.TRUE.equals(redis.opsForValue().setIfAbsent(key, owner, cooldown))) {
            return true;
        }
        return owner.equals(redis.opsForValue().get(key));
    }
}
