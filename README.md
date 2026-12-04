# idempotent-payment-webhook-processor

[![tests](https://github.com/laurence702/idempotent-payment-webhook-processor/actions/workflows/tests.yml/badge.svg)](https://github.com/laurence702/idempotent-payment-webhook-processor/actions/workflows/tests.yml)
[![quality](https://github.com/laurence702/idempotent-payment-webhook-processor/actions/workflows/quality.yml/badge.svg)](https://github.com/laurence702/idempotent-payment-webhook-processor/actions/workflows/quality.yml)
![Python](https://img.shields.io/badge/Python-3.12+-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.165.0-009688?logo=fastapi&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16.6-4169E1?logo=postgresql&logoColor=white)
![Terraform](https://img.shields.io/badge/Terraform-AWS%206.74.0-844FBA?logo=terraform&logoColor=white)
[![license: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

An idempotent payment webhook processor: HMAC-verified FastAPI receiver, Postgres inbox and
outbox, SQS relay with a dead-letter queue, and a worker that applies each event to a ledger once.
Delivery from the provider is at-least-once; the design makes the ledger effect once per event.

It is not a payments product. It uses synthetic events, integrates no real provider, and is not
deployed to AWS (the Terraform is applied to LocalStack only, and refuses any other endpoint).

## The question it answers

> When a payment provider delivers the same webhook many times, concurrently, over a bad
> network, does money move once, and what does that cost at scale?

The local benchmarks establish correctness under duplicate storms, saturation up to 900 RPS on
one uvicorn worker, and worker `SIGKILL` recovery on one 8-CPU / 16 GB host; they do not measure
real AWS SQS or multi-host production throughput.

## Architecture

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
        RL --> Q["queue"] --> D["DLQ (14d retention)"]
    end
    subgraph Apply["4 Worker"]
        Q --> W["handle_message"] --> L["ledger_entries UNIQUE(provider,event_id)"]
    end
    O -. metrics /readyz .-> R
```

Raw SQL over `psycopg` 3 (`psycopg_pool`) keeps locking and conflict behaviour explicit, with
Postgres and LocalStack each budgeted at 1 GB RAM and `max_connections=100`. See
[docs/adr/0001-stack.md](docs/adr/0001-stack.md) and
[docs/adr/0002-inbox-partitioning.md](docs/adr/0002-inbox-partitioning.md) for the sizing and
schema decisions.

## Benchmarks

Recorded runs on 8 CPUs / 16 GB RAM (full table in [docs/benchmarks.md](docs/benchmarks.md)):

| Run id | Scenario | Events | Result | Oracle |
|---|---|---|---|---|
| `s9-pgbench-on-conflict` | `pgbench` `ON CONFLICT` (50 clients, 10s; keyspaces 1 / 1k / 10M) | N/A | 9,219 / 6,981 / 5,672 TPS; 0 failures | N/A |
| `s9-pgbench-select-insert` | `pgbench` `SELECT` then `INSERT` (same setup) | N/A | Aborted (`unique_violation`) at 1 & 1k | Failed under contention |
| `s9-dup-10k` (`ee77102`) | `duplicates.js` 250 RPS over 100 keys (6,251 reqs) | `--events 100 --unique 100` | 0% errors, 0 dropped, p95 12.79 ms | PASS (`ledger=100`, drain `0.019 s`) |
| `s9-ramp-unique` (`ee77102`) | `ramp.js` 25->400 RPS (5,624 reqs) | `--events 5624 --unique 5624` | 0% errors, 0 dropped, p95 10.01 ms | PASS (`ledger=5624`, drain `0.024 s`) |
| `s9-sat-ramp` (`ee77102`) | `ramp.js` 100->1200 RPS (24,342 reqs, 1 uvicorn worker) | `--events 24342 --unique 24342` | 0% errors, 156 dropped at 1200 RPS, p95 88.59 ms | PASS (`ledger=24342`, drain `34.881 s`) |
| `s9-chaos-kill-worker` (`ee77102`) | `duplicates.js` 100 RPS + `SIGKILL` worker mid-run | `--events 1000 --unique 500 --malformed-pct 10 --conflict-pct 5` | 1,000 answered; worker recovered on restart | PASS (`ledger=500`, `quarantine=150`, drain `18.161 s`) |
| Automated tests | `pytest -m "" --collect-only` | 206 total | 123 unit, 81 integration, 2 Terraform | All passing |

## Data flow

1. **Verify & bound**: `POST /webhooks/stripe` caps body size (`413`), verifies `Stripe-Signature`
   (`t=`, `v1=` HMAC-SHA256, `401`), and parses strict event schemas (`200` ignored for unsupported
   types, `400` + quarantine for malformed).
2. **Claim atomically**: `store.claim_event` runs `INSERT ... ON CONFLICT DO NOTHING` into
   `webhook_inbox` and inserts a row into `outbox` in the same transaction before returning `200`
   (or quarantines and returns `409` on payload-hash mismatch).
3. **Relay**: `relay.py` claims unpublished `outbox` rows with `FOR UPDATE SKIP LOCKED`, publishes
   thin messages (`{"inbox_id", "provider", "event_id"}`) to SQS in batches, and marks only
   accepted entries published.
4. **Apply once**: `worker.py` locks the inbox row `FOR UPDATE`, writes one signed integer minor-unit
   row to `ledger_entries` (`UNIQUE (provider, event_id)`), marks the inbox row `processed`, and
   deletes the SQS message only after commit. Poison messages are quarantined and deleted; transient
   failures back off with full jitter until SQS redrives to the DLQ after `max_receive_count`.

## Run locally

Needs Docker and [uv](https://docs.astral.sh/uv/) (plus `k6` and `terraform` for `make verify`).

```bash
make bootstrap   # creates .env with generated signing secret and database password
make up          # Postgres 16.6 and LocalStack 3.8.1 (SQS)
make test        # unit and integration tests
make verify      # full end-to-end done-check -> verify-report/runs/<run-id>/
```

To run the receiver manually and send a signed synthetic event (run twice to see `duplicate`):

```bash
set -a; . ./.env; set +a
uv run uvicorn --factory webhook_processor.receiver:create_app --app-dir src --port 8000
uv run python scripts/send_webhook.py evt_1 1250
```

## Test commands

```bash
make lint        # ruff check and format check
make test-fast   # 123 unit tests (no Docker, no network)
make test        # unit + integration tests (needs make up)
make tf-check    # Terraform fmt, validate, apply/compare/destroy on LocalStack
make hygiene     # publish-safety scan over tracked files and git history
make verify      # end-to-end done-check, one record per run in verify-report/runs/
```

## Correctness guarantees

1. One `(provider, event_id)` produces at most one `webhook_inbox` row and at most one
   `ledger_entries` row (enforced by `UNIQUE` constraints, verified under 100-way contention).
2. Same `event_id` with a different payload hash is quarantined and answered `409`.
3. Money is stored as integer minor units (`BIGINT`, non-zero, capped at `10^10`), never float.
4. The provider is acknowledged (`200`) only after `webhook_inbox` and `outbox` commit together.
5. Nothing is silently dropped: poison payloads are quarantined; repeated failures move to the DLQ.
6. After every load or chaos run, `load/reconcile.py` verifies ledger counts, currency sums,
   quarantine counts, and empty queues.

## Known limitations

- The T3 1-hour soak (`500 RPS x 1 h`) and 1M-event burst have not been run.
- Terraform has only been applied to LocalStack; real AWS SQS, IAM, KMS, and CloudWatch alarms
  are not provisioned.
- `ensure_queues` only creates queues; if queue attributes change, existing queues must be
  recreated (`make down && make up`, which also resets the local database).
- `/metrics` has no authentication; expose it on a private network only.
- Metrics live in each process. Running multiple uvicorn workers gives each worker its own
  counters; multi-process aggregation is not set up (ADR 0001 decision 2 proposes 1 worker default).
- The DLQ depth gauge is SQS's approximate count, refreshed every `WORKER_DLQ_CHECK_SECONDS`.
- `pyproject.toml` uses version ranges; `uv.lock` pins the exact resolved versions.
- Real Lambda concurrency limits cannot be measured on LocalStack; any such note is analysis, not
  measurement.

## Repository layout

```text
src/webhook_processor/   receiver, store, relay, worker, metrics, logs, config, schemas
migrations/              Postgres DDL (inbox, outbox, ledger_entries, quarantine)
infra/terraform/         SQS queue, DLQ (14d retention), and redrive policy
load/                    deterministic event generator, reconciliation oracle, pgbench, k6
tests/                   unit, integration, and Terraform parity tests
docs/adr/                architecture decision records (0001, 0002) and benchmarks.md
scripts/                 preflight, hygiene, send_webhook, verify
```

## License

MIT. See [LICENSE](LICENSE).
