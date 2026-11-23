# 0001. Stack and the three early decisions

Status: decisions 1, 3, 4 and 5 settled (2026-11-22); decision 6 settled (2026-11-23);
decision 2 open until S9 measurement

## Context

Receiver, relay and worker all hit Postgres on every event, so driver and pool choices decide
the throughput ceiling. The project teaches Postgres internals, so SQL stays explicit.

## Decision

Python 3.12+, FastAPI, raw SQL (no ORM), Postgres 16, SQS via LocalStack.

- **Decision 1, Postgres driver (S3, 2026-11-22):** `psycopg` 3
  with `psycopg_pool`. Reasons: built-in async pool; standard `%s` parameters with no
  prepared-statement state to manage, so it works behind PgBouncer in transaction mode; one
  library for the async app and the sync migration runner. Given up: `asyncpg`'s faster binary
  protocol. Not measured here: S9 may show the driver is a bottleneck, and the store is the only
  module that would change. Every connection is set to READ COMMITTED because `claim_event`
  depends on per-statement snapshots.
- **Decision 2, uvicorn workers:** TODO(after S9 measurement). One process or several; pool
  size multiplies per process. Write the pool arithmetic against `max_connections`.
- **Decision 3, inbox partitioning:** accepted in [0002](0002-inbox-partitioning.md): do not
  partition. A UNIQUE constraint on a partitioned table must include the partition key.
- **Decision 4, signature verification (S2, 2026-11-22):** Stripe scheme (`t=`, repeated `v1=`,
  signed `"{t}." + raw body`, HMAC-SHA256 hex) checked against Stripe's webhook docs. Unknown
  entries and `v0` are ignored; a header with two `t` values or a malformed `v1` is rejected;
  the timestamp check runs before the HMAC (cheaper, and Stripe's order only matters for logs);
  all failures return one 401 body. Tolerance is always > 0 (Stripe: 0 disables the check).
- **Decision 5, quarantine and ledger limits (S3, 2026-11-22):** quarantine stores the reason,
  the sha256 and byte length of the rejected body, and a 256-character excerpt in which digit
  runs of 12 or more are replaced; never the full body. `store.quarantine` takes the raw bytes
  and builds the excerpt itself, so a caller cannot pass more; CHECK constraints (excerpt at most
  512 characters, known reasons) are the backstop. Quarantine commits before the 4xx is sent but
  not together with any inbox row. `ledger_entries.amount_minor` is signed, non-zero and capped
  at 10**10 (the same cap as `schemas.py`), enforced by CHECK constraints.
- **Decision 6, thin SQS message (S5, 2026-11-23, settled by maintainer):** the relay sends
  `{"inbox_id", "provider", "event_id"}`; the worker reads `webhook_inbox.raw_body` in the
  transaction where it writes the ledger row. Fat (body in the message) would skip that read, but
  `MAX_BODY_BYTES` may be raised to 1 MiB while an SQS message caps at 256 KB, the payload would
  be copied into the queue and the DLQ, and the worker needs a database round trip for the
  ledger and inbox status anyway. Cost of thin: an inbox row pruned before its message is
  consumed makes the message unprocessable, so inbox retention must exceed queue retention.
  The encoding is one function (`relay.encode_message`). Rules that follow: the worker takes
  `provider` and `event_id` from the inbox row, never from the message; inbox retention must
  exceed queue plus DLQ retention (SQS maximum 14 days) and pruning skips rows still `received`.
  Revisit only if a consumer appears that cannot reach the database.

## What is deliberately excluded

* **ORM:** hides the SQL and the locking behaviour the project exists to demonstrate.
* **Real AWS for benchmarks:** costs money at millions of events and breaks the $0 rule.
* **Kafka:** already covered in the payment-settlement-lakehouse project; SQS is the new surface.

## Consequences

* `make preflight` checks pinned image tags and prints CPUs and memory for every benchmark.
