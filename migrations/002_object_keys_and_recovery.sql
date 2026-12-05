-- 002_object_keys_and_recovery.sql
-- Ledger effects are keyed by the object they describe as well as by event id: a provider can
-- send two events (two ids) for one payment, and charge.refunded carries a running total.

ALTER TABLE ledger_entries
    ADD COLUMN object_id          text,
    -- The object's total magnitude after this entry: the amount for a payment, the running
    -- refunded total for a refund.
    ADD COLUMN object_total_minor bigint;

UPDATE ledger_entries l
   SET object_id = i.raw_body::jsonb #>> '{data,object,id}',
       object_total_minor = abs(l.amount_minor)
  FROM webhook_inbox i
 WHERE i.provider = l.provider AND i.event_id = l.event_id;

-- Rows whose inbox row is gone keep a key that cannot collide with another event.
UPDATE ledger_entries
   SET object_id = event_id, object_total_minor = abs(amount_minor)
 WHERE object_id IS NULL;

ALTER TABLE ledger_entries
    ALTER COLUMN object_id SET NOT NULL,
    ALTER COLUMN object_total_minor SET NOT NULL,
    ADD CONSTRAINT ledger_object_total_covers_entry CHECK (object_total_minor >= abs(amount_minor));

-- One credit per payment object; one debit per running refund total of a charge.
CREATE UNIQUE INDEX ledger_one_payment_per_object
    ON ledger_entries (provider, object_id) WHERE amount_minor > 0;
CREATE UNIQUE INDEX ledger_one_refund_per_total
    ON ledger_entries (provider, object_id, object_total_minor) WHERE amount_minor < 0;

ALTER TABLE quarantine DROP CONSTRAINT quarantine_reason;
ALTER TABLE quarantine ADD CONSTRAINT quarantine_reason
    CHECK (reason IN ('payload_conflict', 'malformed', 'poison', 'object_conflict'));

-- Recovery: how often a row has been sent, so re-queueing a stuck event is bounded.
ALTER TABLE outbox ADD COLUMN publish_count int NOT NULL DEFAULT 0;
UPDATE outbox SET publish_count = 1 WHERE published_at IS NOT NULL;

-- Holds only events not yet applied, so the stuck-event sweep follows the backlog.
CREATE INDEX webhook_inbox_received ON webhook_inbox (id) WHERE status = 'received';
