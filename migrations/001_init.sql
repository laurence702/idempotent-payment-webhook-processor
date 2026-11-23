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
    payload_hash  bytea       NOT NULL,          -- sha256 of the raw body bytes received
    raw_body      text        NOT NULL,          -- bounded by MAX_BODY_BYTES at the edge
    status        text        NOT NULL DEFAULT 'received',
    received_at   timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT webhook_inbox_dedupe UNIQUE (provider, event_id),
    CONSTRAINT webhook_inbox_hash_len CHECK (octet_length(payload_hash) = 32),
    CONSTRAINT webhook_inbox_status CHECK (status IN ('received', 'processed', 'quarantined'))
);

-- Partitioning (ADR 0002, proposed): the inbox is NOT partitioned. Postgres requires a UNIQUE
-- constraint on a partitioned table to include the partition key, so partitioning by
-- received_at would make the key (provider, event_id, received_at) and the same event arriving
-- a day later would no longer conflict, which silently breaks invariant 1.

-- ---------------------------------------------------------------------------
-- outbox: written in the SAME transaction as the inbox row (invariant 4).
-- ---------------------------------------------------------------------------
CREATE TABLE outbox (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    inbox_id      bigint      NOT NULL REFERENCES webhook_inbox (id),
    created_at    timestamptz NOT NULL DEFAULT now(),
    published_at  timestamptz,                   -- NULL = not yet sent to SQS
    -- One outbox row per inbox row, enforced by the database rather than by the store code.
    CONSTRAINT outbox_one_per_inbox UNIQUE (inbox_id)
);

-- The relay's hot query is
--   WHERE published_at IS NULL ORDER BY id LIMIT n FOR UPDATE SKIP LOCKED
-- A partial index holds only unpublished rows. A row leaves the index when the relay sets
-- published_at, so the index size follows the backlog, not the number of events ever received.
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- ---------------------------------------------------------------------------
-- ledger_entries: the business effect. Second dedupe layer (SQS is at-least-once).
-- ---------------------------------------------------------------------------
CREATE TABLE ledger_entries (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider      text        NOT NULL,
    event_id      text        NOT NULL,
    account_id    text        NOT NULL,
    -- Integer minor units, NEVER float (invariant 3). Signed: payments are positive and
    -- refunds negative (the wire amount is always positive; schemas.py applies the sign).
    -- A zero entry has no meaning, and the cap (10**10, same as schemas.py) keeps SUM() far
    -- from the bigint limit.
    amount_minor  bigint      NOT NULL,
    currency      char(3)     NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT ledger_dedupe UNIQUE (provider, event_id),
    CONSTRAINT ledger_amount_nonzero CHECK (amount_minor <> 0),
    CONSTRAINT ledger_amount_cap CHECK (abs(amount_minor) <= 10000000000),
    CONSTRAINT ledger_currency_shape CHECK (currency ~ '^[A-Z]{3}$')
);

-- ---------------------------------------------------------------------------
-- quarantine: bounded, safe record of anything we refused (invariant 5).
-- ---------------------------------------------------------------------------
-- What it may hold: the reason, the hash and byte length of the rejected body, and a short
-- redacted excerpt (store.py: first 256 characters, digit runs of 12 or more replaced).
-- It never holds a full body. The CHECKs below are the backstop if code ever forgets.
CREATE TABLE quarantine (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider      text        NOT NULL,
    event_id      text,                          -- may be unknown if the body was malformed
    reason        text        NOT NULL,
    payload_hash  bytea,                         -- sha256 of the rejected body, when there is one
    body_bytes    int,                           -- length of the rejected body
    body_excerpt  text        NOT NULL,
    attempts      int         NOT NULL DEFAULT 0,
    created_at    timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT quarantine_reason CHECK (reason IN ('payload_conflict', 'malformed', 'poison')),
    CONSTRAINT quarantine_excerpt_bounded CHECK (char_length(body_excerpt) <= 512),
    CONSTRAINT quarantine_hash_len CHECK (payload_hash IS NULL OR octet_length(payload_hash) = 32)
);
