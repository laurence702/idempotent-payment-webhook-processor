-- Variant C: pg_advisory_xact_lock per key, then check and insert.
-- Run: pgbench -n -c 50 -j 4 -T 15 -D keyspace=1000 -f load/pgbench/advisory_lock.sql <db>
\set id random(1, :keyspace)
BEGIN;
SELECT pg_advisory_xact_lock(hashtext('stripe' || 'pgb_' || :id));
WITH ins AS (
    INSERT INTO webhook_inbox (provider, event_id, payload_hash, raw_body)
    SELECT 'stripe', 'pgb_' || :id, sha256(('pgb_' || :id)::bytea), '{"id":"pgb"}'
    WHERE NOT EXISTS (
        SELECT 1 FROM webhook_inbox WHERE provider = 'stripe' AND event_id = 'pgb_' || :id
    )
    RETURNING id
)
INSERT INTO outbox (inbox_id)
SELECT id FROM ins;
COMMIT;
