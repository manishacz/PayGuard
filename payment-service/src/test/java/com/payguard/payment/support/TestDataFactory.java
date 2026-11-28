package com.payguard.payment.support;

import java.util.UUID;

import com.payguard.payment.account.Account;

import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Test helpers. Static factories build in-memory entities for unit tests; the instance methods seed and
 * inspect a real PostgreSQL database with plain JDBC, so integration tests never depend on the code under test.
 */
public class TestDataFactory {

    private final JdbcTemplate jdbc;

    public TestDataFactory(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    // ---- in-memory entities (unit tests) ----

    public static Account newAccount(UUID id, String currency, long balance) {
        return new Account(id, "owner-" + id, currency, balance);
    }

    // ---- database seeding and inspection (integration tests) ----

    /** Empties every table. TRUNCATE does not fire the ledger's append-only row triggers. */
    public void reset() {
        jdbc.execute("TRUNCATE TABLE outbox_events, ledger_entries, idempotency_records, accounts");
    }

    public UUID createAccount(String currency, long balance) {
        UUID id = UUID.randomUUID();
        jdbc.update("INSERT INTO accounts (id, owner_id, currency, balance) VALUES (?, ?, ?, ?)",
                id, "owner-" + id, currency, balance);
        return id;
    }

    public void setBalance(UUID accountId, long balance) {
        jdbc.update("UPDATE accounts SET balance = ? WHERE id = ?", balance, accountId);
    }

    public long balanceOf(UUID accountId) {
        Long balance = jdbc.queryForObject("SELECT balance FROM accounts WHERE id = ?", Long.class, accountId);
        return balance == null ? 0L : balance;
    }

    public long totalBalance() {
        Long total = jdbc.queryForObject("SELECT COALESCE(SUM(balance), 0) FROM accounts", Long.class);
        return total == null ? 0L : total;
    }

    public long minBalance() {
        Long min = jdbc.queryForObject("SELECT COALESCE(MIN(balance), 0) FROM accounts", Long.class);
        return min == null ? 0L : min;
    }

    public long countLedgerEntries() {
        return count("SELECT COUNT(*) FROM ledger_entries");
    }

    public long countDistinctTransfers() {
        return count("SELECT COUNT(DISTINCT transfer_id) FROM ledger_entries");
    }

    public long countOutboxEvents() {
        return count("SELECT COUNT(*) FROM outbox_events");
    }

    public long countIdempotencyRecords(String status) {
        Long count = jdbc.queryForObject(
                "SELECT COUNT(*) FROM idempotency_records WHERE status = ?", Long.class, status);
        return count == null ? 0L : count;
    }

    public String idempotencyStatus(String key) {
        return jdbc.queryForObject(
                "SELECT status FROM idempotency_records WHERE idempotency_key = ?", String.class, key);
    }

    /** Transfers whose DEBIT total differs from their CREDIT total, or that do not have exactly two entries. */
    public long countUnbalancedTransfers() {
        return count("""
                SELECT COUNT(*) FROM (
                    SELECT transfer_id
                    FROM ledger_entries
                    GROUP BY transfer_id
                    HAVING COUNT(*) <> 2
                        OR SUM(CASE WHEN entry_type = 'DEBIT'  THEN amount ELSE 0 END)
                        <> SUM(CASE WHEN entry_type = 'CREDIT' THEN amount ELSE 0 END)
                ) unbalanced
                """);
    }

    /** Accounts whose balance differs from initial balance + credits - debits recorded in the ledger. */
    public long countAccountsNotReconcilingWithLedger(long initialBalance) {
        Long count = jdbc.queryForObject("""
                SELECT COUNT(*) FROM accounts a
                WHERE a.balance <> CAST(? AS BIGINT)
                    + COALESCE((SELECT SUM(l.amount) FROM ledger_entries l
                                WHERE l.account_id = a.id AND l.entry_type = 'CREDIT'), 0)
                    - COALESCE((SELECT SUM(l.amount) FROM ledger_entries l
                                WHERE l.account_id = a.id AND l.entry_type = 'DEBIT'), 0)
                """, Long.class, initialBalance);
        return count == null ? 0L : count;
    }

    /** Cluster-wide deadlock counter for the current database (statistics can lag by about a second). */
    public long deadlockCounter() {
        Long deadlocks = jdbc.queryForObject(
                "SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()", Long.class);
        return deadlocks == null ? 0L : deadlocks;
    }

    private long count(String sql) {
        Long count = jdbc.queryForObject(sql, Long.class);
        return count == null ? 0L : count;
    }
}
