-- V1__init_ledger.sql
-- Double-entry ledger core: accounts, ledger_entries, idempotency_records, outbox_events.
-- All monetary amounts are BIGINT minor units (paise/cents). Never floats, never NUMERIC drift.

-- ---------------------------------------------------------------------------
-- accounts: current materialized balance + optimistic-lock version
-- ---------------------------------------------------------------------------
CREATE TABLE accounts (
    id          UUID         PRIMARY KEY,
    owner_id    VARCHAR(64)  NOT NULL,
    currency    VARCHAR(3)   NOT NULL,
    balance     BIGINT       NOT NULL,
    version     BIGINT       NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT chk_accounts_balance_non_negative CHECK (balance >= 0),
    CONSTRAINT chk_accounts_currency_iso CHECK (currency ~ '^[A-Z]{3}$')
);

CREATE INDEX idx_accounts_owner_id ON accounts (owner_id);

-- ---------------------------------------------------------------------------
-- ledger_entries: append-only audit log. Exactly one DEBIT and one CREDIT per transfer.
-- ---------------------------------------------------------------------------
CREATE TABLE ledger_entries (
    id             UUID         PRIMARY KEY,
    transfer_id    UUID         NOT NULL,
    account_id     UUID         NOT NULL REFERENCES accounts (id),
    entry_type     VARCHAR(6)   NOT NULL,
    amount         BIGINT       NOT NULL,
    balance_after  BIGINT       NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT chk_ledger_entries_amount_positive CHECK (amount > 0),
    CONSTRAINT chk_ledger_entries_balance_after_non_negative CHECK (balance_after >= 0),
    CONSTRAINT chk_ledger_entries_entry_type CHECK (entry_type IN ('DEBIT', 'CREDIT')),
    CONSTRAINT uq_ledger_entries_transfer_entry_type UNIQUE (transfer_id, entry_type)
);

CREATE INDEX idx_ledger_entries_account_created ON ledger_entries (account_id, created_at);

-- Rows are immutable: any UPDATE or DELETE is rejected at the database level.
CREATE FUNCTION forbid_ledger_entries_mutation() RETURNS trigger
    LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'ledger_entries is append-only (% not allowed)', TG_OP;
END;
$$;

CREATE TRIGGER trg_ledger_entries_append_only
    BEFORE UPDATE OR DELETE ON ledger_entries
    FOR EACH ROW EXECUTE FUNCTION forbid_ledger_entries_mutation();

-- ---------------------------------------------------------------------------
-- idempotency_records: one row per Idempotency-Key
-- response_payload holds the cached JSON response (COMPLETED) or {"error":"<CODE>"} (FAILED).
-- Stored as TEXT in Phase 1; see README note on moving to JSONB.
-- ---------------------------------------------------------------------------
CREATE TABLE idempotency_records (
    idempotency_key   VARCHAR(255) PRIMARY KEY,
    request_hash      VARCHAR(64)  NOT NULL,
    status            VARCHAR(16)  NOT NULL,
    response_payload  TEXT,
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT chk_idempotency_records_status CHECK (status IN ('IN_PROGRESS', 'COMPLETED', 'FAILED'))
);

-- ---------------------------------------------------------------------------
-- outbox_events: written in the same transaction as the ledger entries (Phase 2 relays to Kafka)
-- ---------------------------------------------------------------------------
CREATE TABLE outbox_events (
    id              UUID         PRIMARY KEY,
    aggregate_type  VARCHAR(64)  NOT NULL,
    aggregate_id    UUID         NOT NULL,
    event_type      VARCHAR(64)  NOT NULL,
    payload         TEXT         NOT NULL,
    published       BOOLEAN      NOT NULL DEFAULT FALSE,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- The Phase 2 relay polls only unpublished rows, oldest first.
CREATE INDEX idx_outbox_events_unpublished ON outbox_events (created_at) WHERE published = FALSE;
CREATE INDEX idx_outbox_events_aggregate ON outbox_events (aggregate_type, aggregate_id);
