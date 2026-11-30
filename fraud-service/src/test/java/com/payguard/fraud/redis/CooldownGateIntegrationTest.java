package com.payguard.fraud.redis;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.UUID;

import com.payguard.fraud.rules.RuleCode;
import com.payguard.fraud.support.Await;
import com.payguard.fraud.support.RedisTestSupport;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class CooldownGateIntegrationTest {

    private static final Duration COOLDOWN = Duration.ofSeconds(60);

    private static CooldownGate gate;

    @BeforeAll
    static void connect() {
        gate = new CooldownGate(RedisTestSupport.template());
    }

    @Test
    void firstEventTakesTheCooldownAndLaterOnesAreSuppressed() {
        UUID account = UUID.randomUUID();

        assertThat(gate.tryAcquire(RuleCode.VELOCITY, account, UUID.randomUUID(), COOLDOWN)).isTrue();
        assertThat(gate.tryAcquire(RuleCode.VELOCITY, account, UUID.randomUUID(), COOLDOWN)).isFalse();
        assertThat(gate.tryAcquire(RuleCode.VELOCITY, account, UUID.randomUUID(), COOLDOWN)).isFalse();
    }

    @Test
    void theOwningEventIsAllowedThroughAgainSoARolledBackTransactionNeverSwallowsItsAlert() {
        UUID account = UUID.randomUUID();
        UUID owner = UUID.randomUUID();

        assertThat(gate.tryAcquire(RuleCode.VELOCITY, account, owner, COOLDOWN)).isTrue();
        assertThat(gate.tryAcquire(RuleCode.VELOCITY, account, owner, COOLDOWN)).isTrue();
        assertThat(gate.tryAcquire(RuleCode.VELOCITY, account, UUID.randomUUID(), COOLDOWN)).isFalse();
    }

    @Test
    void cooldownsAreIndependentPerRuleAndPerAccount() {
        UUID account = UUID.randomUUID();

        assertThat(gate.tryAcquire(RuleCode.VELOCITY, account, UUID.randomUUID(), COOLDOWN)).isTrue();
        assertThat(gate.tryAcquire(RuleCode.RAPID_DRAIN, account, UUID.randomUUID(), COOLDOWN)).isTrue();
        assertThat(gate.tryAcquire(RuleCode.VELOCITY, UUID.randomUUID(), UUID.randomUUID(), COOLDOWN)).isTrue();
    }

    @Test
    void theCooldownExpires() {
        UUID account = UUID.randomUUID();
        Duration shortCooldown = Duration.ofMillis(800);

        assertThat(gate.tryAcquire(RuleCode.STRUCTURING, account, UUID.randomUUID(), shortCooldown)).isTrue();
        assertThat(gate.tryAcquire(RuleCode.STRUCTURING, account, UUID.randomUUID(), shortCooldown)).isFalse();

        Await.sleep(1_200);

        assertThat(gate.tryAcquire(RuleCode.STRUCTURING, account, UUID.randomUUID(), shortCooldown)).isTrue();
    }
}
