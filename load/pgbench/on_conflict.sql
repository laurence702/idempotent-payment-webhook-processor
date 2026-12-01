-- Variant A: INSERT ... ON CONFLICT DO NOTHING (production path).
-- Run: pgbench -n -c 50 -j 4 -T 15 -D keyspace=1000 -f load/pgbench/on_conflict.sql <db>
\set id random(1, :keyspace)
BEGIN;
WITH ins AS (
    INSERT INTO webhook_inbox (provider, event_id, payload_hash, raw_body)
    VALUES ('stripe', 'pgb_' || :id, sha256(('pgb_' || :id)::bytea), '{"id":"pgb"}')
    ON CONFLICT (provider, event_id) DO NOTHING
    RETURNING id
)
INSERT INTO outbox (inbox_id)
SELECT id FROM ins;
COMMIT;
