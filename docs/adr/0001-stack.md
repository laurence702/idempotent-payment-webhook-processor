# 0001. Stack and the three early decisions

Status: proposed (2026-11-22)

## Context

Receiver, relay and worker all hit Postgres on every event, so driver and pool choices decide
the throughput ceiling. The project teaches Postgres internals, so SQL stays explicit.

## Decision

Python 3.12+, FastAPI, raw SQL (no ORM), Postgres 16, SQS via LocalStack.

- **Decision 1, Postgres driver:** TODO(you). Options: `psycopg` 3 (standard `%s`, built-in
  pool, works behind PgBouncer transaction mode) vs `asyncpg` (faster binary protocol,
  prepared-statement interplay with PgBouncer). Write the choice and what you gave up.
- **Decision 2, uvicorn workers:** TODO(you, after S9 measurement). One process or several; pool
  size multiplies per process. Write the pool arithmetic against `max_connections`.
- **Decision 3, inbox partitioning:** TODO(you, see migrations/001_init.sql). A UNIQUE
  constraint on a partitioned table must include the partition key.
- **Decision 4, signature verification (S2, 2026-11-22):** Stripe scheme (`t=`, repeated `v1=`,
  signed `"{t}." + raw body`, HMAC-SHA256 hex) checked against Stripe's webhook docs. Unknown
  entries and `v0` are ignored; a header with two `t` values or a malformed `v1` is rejected;
  the timestamp check runs before the HMAC (cheaper, and Stripe's order only matters for logs);
  all failures return one 401 body. Tolerance is always > 0 (Stripe: 0 disables the check).

## What is deliberately excluded

* **ORM:** hides the SQL and the locking behaviour the project exists to demonstrate.
* **Real AWS for benchmarks:** costs money at millions of events and breaks the $0 rule.
* **Kafka:** already covered in the payment-settlement-lakehouse project; SQS is the new surface.

## Consequences

* `make preflight` checks pinned image tags and prints CPUs and memory for every benchmark.
