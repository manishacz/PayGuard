package com.payguard.payment.transfer;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.payguard.payment.TestcontainersConfiguration;
import com.payguard.payment.common.error.InsufficientFundsException;
import com.payguard.payment.support.TestDataFactory;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Proves the Phase 1 invariants under contention, against a real PostgreSQL container (no H2):
 * 50 transfers fired at the same instant across 5 accounts, including opposing A->B / B->A pairs.
 * <p>
 * Workload design (deterministic, so exact counts can be asserted):
 * <ul>
 *   <li>Every 10th transfer (5 of 50) asks for 500,001, more than the entire system holds (500,000),
 *       so it must fail with INSUFFICIENT_FUNDS no matter how the others interleave.</li>
 *   <li>The other 45 are 1,000-8,999 units. An account sends at most 10 transfers, so it can never
 *       run out of funds, and all 45 must succeed.</li>
 * </ul>
 */
@SpringBootTest
@Import(TestcontainersConfiguration.class)
class TransferConcurrencyIntegrationTest {

    private static final int ACCOUNT_COUNT = 5;
    private static final int TRANSFER_COUNT = 50;
    private static final long INITIAL_BALANCE = 100_000L;
    private static final long TOTAL_LIQUIDITY = ACCOUNT_COUNT * INITIAL_BALANCE;
    private static final long OVERDRAFT_AMOUNT = TOTAL_LIQUIDITY + 1;

    @Autowired
    private TransferService transferService;
    @Autowired
    private JdbcTemplate jdbcTemplate;

    private TestDataFactory data;

    @BeforeEach
    void setUp() {
        data = new TestDataFactory(jdbcTemplate);
        data.reset();
    }

    @Test
    @Timeout(120)
    void fiftyParallelTransfersConserveMoneyAndNeverDeadlock() throws Exception {
        List<UUID> accounts = new ArrayList<>();
        for (int i = 0; i < ACCOUNT_COUNT; i++) {
            accounts.add(data.createAccount("INR", INITIAL_BALANCE));
        }
        assertThat(data.totalBalance()).isEqualTo(TOTAL_LIQUIDITY);
        long deadlocksBefore = data.deadlockCounter();

        AtomicInteger succeeded = new AtomicInteger();
        AtomicInteger insufficientFunds = new AtomicInteger();
        AtomicInteger deadlocks = new AtomicInteger();
        ConcurrentLinkedQueue<Throwable> unexpected = new ConcurrentLinkedQueue<>();

        CountDownLatch ready = new CountDownLatch(TRANSFER_COUNT);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(TRANSFER_COUNT);
        List<Future<?>> futures = new ArrayList<>();

        try {
            for (int i = 0; i < TRANSFER_COUNT; i++) {
                TransferRequest request = requestFor(i, accounts);
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    try {
                        start.await();
                        transferService.execute(UUID.randomUUID().toString(), request);
                        succeeded.incrementAndGet();
                    } catch (InsufficientFundsException expected) {
                        insufficientFunds.incrementAndGet();
                    } catch (Throwable failure) {
                        if (isDeadlock(failure)) {
                            deadlocks.incrementAndGet();
                        }
                        unexpected.add(failure);
                    }
                }));
            }

            assertThat(ready.await(30, TimeUnit.SECONDS)).as("all workers ready").isTrue();
            start.countDown(); // release all 50 at the same instant

            for (Future<?> future : futures) {
                future.get(60, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        // Deadlock immunity
        assertThat(deadlocks.get()).as("PostgreSQL deadlock exceptions").isZero();
        assertThat(unexpected).as("unexpected failures").isEmpty();
        assertThat(data.deadlockCounter() - deadlocksBefore).as("pg_stat_database deadlock delta").isZero();

        // Expected outcome split
        assertThat(succeeded.get()).as("successful transfers").isEqualTo(45);
        assertThat(insufficientFunds.get()).as("overdraft attempts rejected").isEqualTo(5);

        // Conservation of money and solvency
        assertThat(data.minBalance()).as("no negative balance").isGreaterThanOrEqualTo(0);
        assertThat(data.totalBalance()).as("sum of balances").isEqualTo(TOTAL_LIQUIDITY);

        // Double-entry audit: one DEBIT + one CREDIT per transfer, equal amounts, balances reconcile with the ledger
        assertThat(data.countDistinctTransfers()).isEqualTo(succeeded.get());
        assertThat(data.countLedgerEntries()).isEqualTo(2L * succeeded.get());
        assertThat(data.countUnbalancedTransfers()).as("transfers where DEBIT != CREDIT").isZero();
        assertThat(data.countAccountsNotReconcilingWithLedger(INITIAL_BALANCE))
                .as("accounts whose balance disagrees with the ledger").isZero();

        // Outbox parity and idempotency bookkeeping
        assertThat(data.countOutboxEvents()).as("outbox events").isEqualTo(succeeded.get());
        assertThat(data.countIdempotencyRecords("COMPLETED")).isEqualTo(succeeded.get());
        assertThat(data.countIdempotencyRecords("FAILED")).isEqualTo(insufficientFunds.get());
        assertThat(data.countIdempotencyRecords("IN_PROGRESS")).isZero();
    }

    /**
     * Pairs of adjacent requests use the same two accounts in opposite directions (A->B then B->A),
     * the classic deadlock shape for naive locking. Every 10th request is the guaranteed overdraft.
     */
    private static TransferRequest requestFor(int index, List<UUID> accounts) {
        int pair = (index / 2) % ACCOUNT_COUNT;
        UUID a = accounts.get(pair);
        UUID b = accounts.get((pair + 1) % ACCOUNT_COUNT);
        boolean forward = index % 2 == 0;
        UUID from = forward ? a : b;
        UUID to = forward ? b : a;
        long amount = index % 10 == 9 ? OVERDRAFT_AMOUNT : 1_000L + (index * 777L) % 8_000L;
        return new TransferRequest(from, to, amount, "INR");
    }

    /** Walks the cause chain looking for PostgreSQL's deadlock SQLSTATE (40P01) or message. */
    private static boolean isDeadlock(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLException sqlException && "40P01".equals(sqlException.getSQLState())) {
                return true;
            }
            String message = cause.getMessage();
            if (message != null && message.toLowerCase().contains("deadlock detected")) {
                return true;
            }
            if (cause.getCause() == cause) {
                break;
            }
        }
        return false;
    }
}
