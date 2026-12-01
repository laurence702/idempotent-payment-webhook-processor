# idempotent-payment-webhook-processor

[![license: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

<!-- TODO(S10): CI badge and tech badges with pinned versions -->

An idempotent payment webhook processor: HMAC-verified FastAPI receiver, Postgres inbox and
outbox, SQS relay with a dead-letter queue, and a worker that applies each event to a ledger once.
Delivery from the provider is at-least-once; the design makes the ledger effect once per event.

It is not a payments product. It uses synthetic events, integrates no real provider, and is not
deployed to AWS (Terraform will be validated against LocalStack only).

## Status

Work in progress. Built and tested:

- Typed settings that fail at startup without echoing secrets.
- Stripe-shaped event schemas (`payment_intent.succeeded`, `charge.refunded`) with strict parsing.
- Signature verification: Stripe's `Stripe-Signature` header format (`t=`, repeated `v1=`, HMAC-SHA256
  over `"{t}." + raw body`), checked against Stripe's webhook documentation; not tested against
  Stripe's own libraries.
- Postgres schema and migration runner, and the idempotency store: one
  `INSERT ... ON CONFLICT DO NOTHING` claims an event, and a reused id with a different payload is
  quarantined.
- The HTTP receiver: `POST /webhooks/stripe`, `/healthz`, `/readyz`. It acknowledges only after
  the inbox and outbox rows have committed.
- The outbox relay: claims unpublished rows with `FOR UPDATE SKIP LOCKED`, publishes a thin message
  to SQS in batches, and marks a row published only for entries SQS accepted.
- The worker: reads the inbox row named by the message, writes one ledger row and marks the inbox row
  processed in one transaction, and deletes the SQS message only after that commit. A message that
  can never succeed is recorded in quarantine; one that keeps failing ends in the dead-letter queue.
- Metrics and logs: Prometheus counters for every receiver answer (by outcome), relay publishes and
  rejects, worker results (processed, duplicate, poison, retried), refused deletes, and a DLQ depth
  gauge. The receiver serves `/metrics`; the relay and worker serve it on ports 9101 and 9102
  (loopback by default). Logs are one JSON object per line with the event id, never the body.

Not built yet: Terraform, load and chaos tests, and `make verify` (the end-to-end
done-check).

## The question it answers

> When a payment provider delivers the same webhook many times, concurrently, over a bad
> network, does money move once, and what does that cost at millions of events?

## Architecture

<!-- TODO(S10): rendered architecture image plus the Mermaid below -->

```mermaid
flowchart LR
    subgraph Edge["1 Receiver"]
        P["Provider"] --> R["FastAPI: verify HMAC, size cap"]
    end
    subgraph Store["2 Postgres"]
        R --> I["webhook_inbox UNIQUE(provider,event_id)"]
        I --> O["outbox (same transaction)"]
    end
    subgraph Queue["3 SQS"]
        O --> RL["relay: SKIP LOCKED batches"]
        RL --> Q["queue"] --> D["DLQ"]
    end
    subgraph Apply["4 Worker"]
        Q --> W["handle_message"] --> L["ledger_entries UNIQUE(provider,event_id)"]
    end
```

## Benchmarks

None yet. Numbers appear in [docs/benchmarks.md](docs/benchmarks.md) only after recorded runs.

## Run locally

Needs Docker and [uv](https://docs.astral.sh/uv/).

```bash
make bootstrap   # creates .env with a generated signing secret and database password
make up          # Postgres and LocalStack
make test        # unit and integration tests
set -a; . ./.env; set +a; uv run uvicorn --factory webhook_processor.receiver:create_app --app-dir src --port 8000
```

In a second terminal, send a signed synthetic event (run it twice to see `duplicate`):

```bash
set -a; . ./.env; set +a; uv run python scripts/send_webhook.py evt_1 1250
```

## Known limitations

- Slices after observability are not implemented (see Status). No benchmark has been run.
- `/metrics` has no authentication; expose it on a private network only.
- Metrics live in each process. Running the receiver with several uvicorn workers would give each
  worker its own counters, and a scrape would see only one; multi-process aggregation is not set up.
- The DLQ depth gauge is SQS's approximate count, refreshed every `WORKER_DLQ_CHECK_SECONDS`.
- `pyproject.toml` uses version ranges; `uv.lock` pins the exact resolved versions.
- Real Lambda concurrency limits cannot be measured on LocalStack; any such note is analysis, not measurement.

## License

MIT
