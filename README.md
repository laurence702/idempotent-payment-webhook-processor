# payment-webhook-processor

[![license: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

<!-- TODO(S10): CI badge, tech badges with pinned versions, from .agents/templates/README.template.md -->

An idempotent payment webhook processor: HMAC-verified FastAPI receiver, Postgres inbox and
outbox, SQS relay with a dead-letter queue, and a worker that applies each event to a ledger
exactly once.

It is not a payments product. It uses synthetic events, integrates no real provider, and is not
deployed to AWS (Terraform is validated against LocalStack only).

## The question it answers

> When a payment provider delivers the same webhook many times, concurrently, over a bad
> network, does money move exactly once, and what does that cost at millions of events?

## Architecture

<!-- TODO(S10): rendered image at docs/assets/architecture-diagram.png plus the Mermaid below -->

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

```bash
make bootstrap
make preflight
make up
make verify
```

## Known limitations

- Work in progress: slices S1 to S10 are tracked in the build plan, not yet implemented.
- Real Lambda concurrency limits cannot be measured on LocalStack; any such note is analysis, not measurement.

## License

MIT
