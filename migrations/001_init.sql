-- 001_init.sql  (S3)
-- Four tables. The unique constraints ARE the idempotency guarantee: a check
-- done in application code ("if not exists, insert") has a race; a unique index does not.

-- ---------------------------------------------------------------------------
-- webhook_inbox: one row per (provider, event_id) ever accepted.
-- ---------------------------------------------------------------------------
CREATE TABLE webhook_inbox (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider      text        NOT NULL,
    event_id      text        NOT NULL,
    payload_hash  bytea       NOT NULL,          -- sha256 of the raw body
    raw_body      text        NOT NULL,          -- bounded by MAX_BODY_BYTES at the edge
    status        text        NOT NULL DEFAULT 'received',  -- received | processed | quarantined
    received_at   timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT webhook_inbox_dedupe UNIQUE (provider, event_id)
);

-- DECISION 3 (you, write it in ADR 0002): partitioning.
--   Postgres requires a UNIQUE constraint on a partitioned table to INCLUDE the
--   partition key. Partitioning by received_at would make UNIQUE(provider, event_id,
--   received_at), and the same event arriving a day later would NOT conflict.
--   That silently breaks invariant 1. Options:
--     (a) do not partition the inbox; prune by batched DELETE (cost: bloat, vacuum)
--     (b) hash-partition by (provider, event_id): dedupe stays global, but time-based
--         retention (drop old partition) is lost
--     (c) split: small unpartitioned `idempotency_keys(provider,event_id,created_at)`
--         that stays tiny (TTL delete), big inbox partitioned by time without UNIQUE
--   Pick one, justify with the volume you intend to claim (millions), and measure in S9.

-- ---------------------------------------------------------------------------
-- outbox: written in the SAME transaction as the inbox row (invariant 4).
-- ---------------------------------------------------------------------------
CREATE TABLE outbox (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    inbox_id      bigint      NOT NULL REFERENCES webhook_inbox (id),
    created_at    timestamptz NOT NULL DEFAULT now(),
    published_at  timestamptz              -- NULL = not yet sent to SQS
);

-- TODO(you, S5): the relay's hot query is
--   WHERE published_at IS NULL ORDER BY id LIMIT n FOR UPDATE SKIP LOCKED
-- A full index on published_at gets huge and mostly useless once rows are published.
-- Write a PARTIAL index instead: CREATE INDEX ... ON outbox (id) WHERE published_at IS NULL;
-- Then explain in a comment why the index stays small however many rows are published.

-- ---------------------------------------------------------------------------
-- ledger_entries: the business effect. Second dedupe layer (SQS is at-least-once).
-- ---------------------------------------------------------------------------
CREATE TABLE ledger_entries (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider      text        NOT NULL,
    event_id      text        NOT NULL,
    account_id    text        NOT NULL,
    amount_minor  bigint      NOT NULL,          -- integer minor units, NEVER float (invariant 3)
    currency      char(3)     NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT ledger_dedupe UNIQUE (provider, event_id)
);
-- TODO(you): should amount_minor allow negatives (refunds)? Decide, then add a CHECK
-- that matches the decision. Document it in the migration, not only in your head.

-- ---------------------------------------------------------------------------
-- quarantine: bounded, safe record of anything we refused (invariant 5).
-- ---------------------------------------------------------------------------
CREATE TABLE quarantine (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider      text        NOT NULL,
    event_id      text,                          -- may be unknown if the body was malformed
    reason        text        NOT NULL,          -- payload_conflict | malformed | poison
    body_excerpt  text        NOT NULL,          -- first N bytes only, never the full body
    attempts      int         NOT NULL DEFAULT 0,
    created_at    timestamptz NOT NULL DEFAULT now()
);
-- TODO(you): which raw fields are unsafe to store even truncated (card numbers, PII)?
-- Decide what body_excerpt may contain and enforce it in code, not by convention.
