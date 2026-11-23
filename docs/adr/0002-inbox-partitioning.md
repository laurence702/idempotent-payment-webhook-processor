# 0002. The inbox is not partitioned

Status: proposed (2026-11-22), for the maintainer to confirm or change

## Context

Invariant 1 rests on `UNIQUE (provider, event_id)` on `webhook_inbox`. Postgres requires a
UNIQUE constraint on a partitioned table to include the partition key. Partitioning by
`received_at` would make the key `(provider, event_id, received_at)`: the same event arriving
on a later day would not conflict and would be processed twice.

## Options

a. Do not partition. Prune old rows with batched `DELETE`. Cost: table bloat and vacuum work.
b. Hash-partition by `(provider, event_id)`. Dedupe stays global; dropping a time range as one
   cheap operation is lost.
c. A small unpartitioned key table (`provider`, `event_id`, `created_at`, TTL delete) plus a
   time-partitioned inbox without UNIQUE. More moving parts, and two tables must agree.

## Decision (proposed)

Option a. It keeps the idempotency guarantee in one constraint and one table. Retention must
not delete rows younger than the longest period in which a provider may redeliver an event,
because `store.claim_event` treats a missing row as "never seen".

## Not yet measured

Bloat and vacuum cost at millions of rows. S9 records the inbox size and autovacuum behaviour
with run ids in `docs/benchmarks.md`; if they hurt, move to option c.
