-- V2__outbox_relay_columns.sql
-- Adds what the outbox relay needs: a stored Kafka partition key and a publish timestamp.

ALTER TABLE outbox_events ADD COLUMN partition_key VARCHAR(64);
ALTER TABLE outbox_events ADD COLUMN published_at  TIMESTAMPTZ;

-- Backfill rows written in Phase 1
UPDATE outbox_events SET partition_key = payload::jsonb ->> 'fromAccountId' WHERE partition_key IS NULL;
UPDATE outbox_events SET published_at = created_at WHERE published = TRUE AND published_at IS NULL;

ALTER TABLE outbox_events ALTER COLUMN partition_key SET NOT NULL;

-- The relay orders by (created_at, id); index exactly that so a large backlog is never re-sorted per poll
DROP INDEX idx_outbox_events_unpublished;
CREATE INDEX idx_outbox_events_unpublished ON outbox_events (created_at, id) WHERE published = FALSE;
