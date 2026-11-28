-- V1__init_fraud.sql
-- fraud-service schema (database `fraud`). processed_events gives idempotent consumption;
-- fraud_alerts doubles as the service's outbox (published flag) so alerts are never lost or invented.

CREATE TABLE processed_events (
    event_id      UUID PRIMARY KEY,
    processed_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE fraud_alerts (
    id               UUID PRIMARY KEY,
    source_event_id  UUID         NOT NULL,
    transfer_id      UUID         NOT NULL,
    account_id       UUID         NOT NULL,
    rule_code        VARCHAR(32)  NOT NULL,
    severity         VARCHAR(8)   NOT NULL,
    details          TEXT         NOT NULL,
    status           VARCHAR(16)  NOT NULL DEFAULT 'OPEN',
    published        BOOLEAN      NOT NULL DEFAULT FALSE,
    published_at     TIMESTAMPTZ,
    occurred_at      TIMESTAMPTZ  NOT NULL,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT uq_fraud_alerts_event_rule UNIQUE (source_event_id, rule_code),
    CONSTRAINT chk_fraud_alerts_severity CHECK (severity IN ('LOW','MEDIUM','HIGH')),
    CONSTRAINT chk_fraud_alerts_status   CHECK (status IN ('OPEN','APPROVED','REJECTED'))
);
CREATE INDEX idx_fraud_alerts_unpublished ON fraud_alerts (created_at) WHERE published = FALSE;
CREATE INDEX idx_fraud_alerts_account ON fraud_alerts (account_id, created_at);
