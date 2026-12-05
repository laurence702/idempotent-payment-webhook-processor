# 0001. Stack and the three early decisions

Status: decisions 1, 3, 4 and 5 settled (2026-11-22); decision 6 settled (2026-11-23); decisions 7, 8, 9 and 10 settled (2026-12-01);
decision 2 measured in S9 (2026-12-01), proposed 1 worker default; decisions 11 and 12 proposed
(2026-12-05)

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
- **Decision 2, uvicorn workers (S9, 2026-12-01, proposed):** Keep 1 uvicorn worker by default
  (multi-process `/metrics` aggregation is not set up, per decision 9). S9 measured 1 worker
  on a ramp from 100 to 1,200 RPS (24,342 unique events) with 0% errors and a whole-run p95 of
  88.59 ms, with 156 dropped iterations at the 1,200 RPS stage (sequential worker drained in
  34.88 s). Pool arithmetic:
  `(api_workers * db_pool_max) + relay_pool_max + worker_pool_max <= postgres_max_connections - 10`.
  With `db_pool_max=20` and `postgres_max_connections=100`, 1 API worker uses at most 60
  connections (20 + 20 + 20) and 2 workers use 80, leaving headroom of 10.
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
  Update 2026-12-04: AWS raised the SQS maximum message size from 256 KB to 1 MiB in August 2025
  (https://aws.amazon.com/about-aws/whats-new/2025/08/amazon-sqs-max-payload-size-1mib), so the
  size-limit reason above no longer holds. The decision stands on the other reasons: no payload
  copies in the queue or DLQ, and a database round trip that happens either way.
- **Decision 7, receiver on InvariantViolation (S6, 2026-11-23, settled 2026-12-01):** answer 500 with a
  generic body and log the exception, nothing recorded. Not 503: that status means "busy, retry
  soon" and would hide a bug or a wrong isolation level inside capacity alerts. The provider
  retries either way, and the retry is safe because the claim is idempotent.
- **Decision 8, worker failure paths (S6, 2026-11-23, settled 2026-12-01):** one transaction per message:
  lock the inbox row `FOR UPDATE`, parse, `INSERT ... ON CONFLICT DO NOTHING` into the ledger,
  mark the row `processed`. The lock only makes a concurrent redelivery wait and report
  `duplicate`; the ledger UNIQUE constraint is what prevents a second row. A message that can
  never succeed (unparseable, no inbox row, stored body no longer parses, id mismatch) is written
  to `quarantine` as `poison`, the inbox row is marked `quarantined`, and the message is deleted:
  the quarantine row is the durable record, and sending it to the DLQ as well would only repeat it
  `max_receive_count` times first. Any other failure rolls back, keeps the message, and sets its
  visibility to a full-jitter exponential delay (`worker_backoff_*`); after `max_receive_count`
  receives SQS moves it to the DLQ. A refused `delete_message_batch` entry is logged and left to be
  redelivered, which the ledger constraint absorbs.
- **Decision 9, metrics and logs (S7, 2026-12-01, settled 2026-12-01):** `prometheus_client` with its
  default in-process registry. The receiver serves `/metrics` on its own port; the relay and the
  worker, which have no HTTP server, each start the library's exposition server on a separate
  port bound to loopback by default, since the endpoint has no auth. Poison is counted from the
  worker's result, not from the DLQ, because decision 8 keeps poison out of the DLQ; DLQ depth is a
  gauge the worker refreshes between batches with one `get_queue_attributes` call, so a scrape
  never waits on SQS. Counters increment only after the transaction commits, so a rolled-back
  relay pass that is republished later is not counted twice. Labelled series are created at zero
  at import, so `absent()` and `rate()` alerts work before the first event. Logs are one JSON
  line per record; only an allow-list of `extra` keys is written, so a body or signature header
  cannot be logged by accident. Not covered: several uvicorn workers in one container (each has
  its own registry; needs `prometheus_client` multi-process mode, tied to open decision 2) and
  request latency histograms (S9 measures latency with the load tools).
  Update 2026-12-05: the receiver no longer serves `/metrics` on the public app; see decision 12.
- **Decision 10, queue infrastructure (S8, 2026-12-01, settled 2026-12-01):** `infra/terraform`
  declares the DLQ (14-day retention, the SQS maximum) and the main queue with a redrive policy,
  with the AWS provider pinned to 6.74.0. SQS keeps a message's original enqueue time when it moves
  to the DLQ, so a DLQ with the source queue's 4-day retention would expire redriven messages early;
  `ensure_queues` now sets the same retention. The endpoint variable must point at LocalStack on
  this machine, so a plan against real AWS fails validation; deploying for real is a deliberate edit
  to that check. `make tf-check` applies the module to LocalStack, compares every queue attribute
  with the queues `ensure_queues` builds, runs `ensure_queues` on the Terraform queues, and requires
  an empty follow-up plan. That check found that LocalStack compares a redrive policy as a string:
  `json.dumps` with spaces made `create_queue` reject a Terraform-built queue, so `ensure_queues`
  now writes the compact form `jsonencode` writes. Real SQS was not tested. `ensure_queues` only
  creates; on queues whose attributes changed it fails at start instead of converging. Settled: keep
  it for local runs, and in a Terraform-managed deployment have the relay and worker look queues up
  by name and never call `create_queue`, so the processes need no permission to change
  infrastructure. The look-up-only mode is not built yet, since nothing is deployed.

- **Decision 11, ledger effects keyed by object (2026-12-05, proposed):** deduplicating on the event
  id alone credited one payment twice when two events with different ids reported it, which providers
  document as possible (https://docs.stripe.com/webhooks). It also booked each `charge.refunded`
  running total as a new amount, so refunds of 300 then 200 were booked as 800. The ledger now stores
  the object id and the object's total after each entry: one credit per payment intent, and a refund
  books the difference from the highest total already booked, so order does not matter. A per-object
  advisory lock serialises the read and the insert; partial unique indexes are the backstop. A second
  event that disagrees on amount, account or currency is quarantined as `object_conflict`. Cost: one
  lock and one indexed read per event. Not covered: linking a refund to its payment.
- **Decision 12, recovery and retention (2026-12-05, proposed):** a message that reached the DLQ or
  expired left its event `received` for good, and a provider redelivery was answered `duplicate`. The
  relay now marks unpublished any event sent more than `relay_requeue_after_seconds` (900) ago and
  still `received`, up to `relay_max_publishes` (5) sends, then reports it in `webhook_inbox_stuck`.
  Re-sending is safe because of decisions 8 and 11. Chosen over re-queueing on provider redelivery,
  which depends on the provider still retrying. `prune.py` deletes applied events and quarantine rows
  older than a given age (floor 30 days). The receiver's metrics moved to their own port, and the SQS
  client has explicit timeouts because the relay holds row locks during the call.

## What is deliberately excluded

* **ORM:** hides the SQL and the locking behaviour the project exists to demonstrate.
* **Real AWS for benchmarks:** costs money at millions of events and breaks the $0 rule.
* **Kafka:** already covered in the payment-settlement-lakehouse project; SQS is the new surface.

## Consequences

* `make preflight` checks pinned image tags and prints CPUs and memory for every benchmark.
