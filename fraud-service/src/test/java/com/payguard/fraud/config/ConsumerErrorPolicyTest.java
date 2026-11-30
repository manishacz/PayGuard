package com.payguard.fraud.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.ConnectException;
import java.sql.SQLTransientConnectionException;

import com.payguard.fraud.event.MalformedEventException;

import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.BackOffExecution;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.util.backoff.FixedBackOff;

class ConsumerErrorPolicyTest {

    private final ConsumerErrorPolicy policy = new ConsumerErrorPolicy(
            new ConsumerProperties(3, 1_000, 30_000, 3, 1_000));

    @Test
    void redisAndDatabaseOutagesAreTransient() {
        assertThat(ConsumerErrorPolicy.isTransient(new RedisConnectionFailureException("redis down"))).isTrue();
        assertThat(ConsumerErrorPolicy.isTransient(new QueryTimeoutException("redis timeout"))).isTrue();
        assertThat(ConsumerErrorPolicy.isTransient(new CannotCreateTransactionException("db down"))).isTrue();
        assertThat(ConsumerErrorPolicy.isTransient(new SQLTransientConnectionException("pool exhausted"))).isTrue();
        assertThat(ConsumerErrorPolicy.isTransient(new ConnectException("refused"))).isTrue();
    }

    @Test
    void theCauseChainIsInspectedBecauseTheContainerWrapsListenerFailures() {
        Exception wrapped = new ListenerExecutionFailedException("listener failed",
                new RuntimeException("processing failed", new RedisConnectionFailureException("redis down")));

        assertThat(ConsumerErrorPolicy.isTransient(wrapped)).isTrue();
    }

    @Test
    void bugsAndConstraintViolationsAreNotTransient() {
        assertThat(ConsumerErrorPolicy.isTransient(new IllegalStateException("bug"))).isFalse();
        assertThat(ConsumerErrorPolicy.isTransient(new DataIntegrityViolationException("duplicate key"))).isFalse();
        assertThat(ConsumerErrorPolicy.isTransient(new MalformedEventException("bad payload"))).isFalse();
        assertThat(ConsumerErrorPolicy.isTransient(
                new ListenerExecutionFailedException("wrapped", new IllegalArgumentException("bad")))).isFalse();
    }

    @Test
    void transientFailuresRetryForeverWithBackOffCappedAtThirtySeconds() {
        BackOff backOff = policy.backOffFor(new RedisConnectionFailureException("redis down"));

        assertThat(backOff).isInstanceOf(ExponentialBackOff.class);
        BackOffExecution execution = backOff.start();
        long previous = 0;
        for (int attempt = 0; attempt < 100; attempt++) {
            long wait = execution.nextBackOff();
            assertThat(wait).as("attempt %d must never stop", attempt).isNotEqualTo(BackOffExecution.STOP);
            assertThat(wait).isBetween(1_000L, 30_000L);
            assertThat(wait).isGreaterThanOrEqualTo(previous);
            previous = wait;
        }
        assertThat(previous).isEqualTo(30_000L);
    }

    @Test
    void unexpectedFailuresGetThreeRetriesThenStop() {
        BackOff backOff = policy.backOffFor(new IllegalStateException("bug"));

        assertThat(backOff).isInstanceOf(FixedBackOff.class);
        BackOffExecution execution = backOff.start();
        assertThat(execution.nextBackOff()).isEqualTo(1_000L);
        assertThat(execution.nextBackOff()).isEqualTo(1_000L);
        assertThat(execution.nextBackOff()).isEqualTo(1_000L);
        assertThat(execution.nextBackOff()).isEqualTo(BackOffExecution.STOP);
    }
}
