-- Variant B: SELECT then INSERT if missing (racy baseline; expected to hit unique violations).
-- Run: pgbench -n -c 50 -j 4 -T 15 -D keyspace=1000 -f load/pgbench/select_insert.sql <db>
\set id random(1, :keyspace)
BEGIN;
SELECT count(*) AS cnt FROM webhook_inbox WHERE provider = 'stripe' AND event_id = 'pgb_' || :id \gset
\if :cnt = 0
WITH ins AS (
    INSERT INTO webhook_inbox (provider, event_id, payload_hash, raw_body)
    VALUES ('stripe', 'pgb_' || :id, sha256(('pgb_' || :id)::bytea), '{"id":"pgb"}')
    RETURNING id
)
INSERT INTO outbox (inbox_id)
SELECT id FROM ins;
\endif
COMMIT;
