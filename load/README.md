# Load and chaos harness (S9)

Every run: seeded generator -> system under test -> `reconcile.py` oracle. Pass/fail is
**correctness first** (invariant 6), latency second. Every run records CPUs, memory profile
and a run id in `docs/benchmarks.md`. k6, the app and Postgres share one machine, so the
saturation point is a measurement of this machine, not a claim about "10k RPS".

| Tier | Where | Scenarios |
|---|---|---|
| T1 smoke | CI, seconds | 1k events, 100x same key, oracle passes |
| T2 local | minutes, run ids | pgbench variants; same key x100k; unique-key ramp to saturation; 1M-event burst drain; 10% malformed mixed in; direct-SQS flood (worker drain, HTTP out of loop) |
| T3 soak | manual, once, background | 500 rps x 1 h (1.8M events); watch pool exhaustion, dead tuples, autovacuum lag, RSS growth |
| Chaos | during T2/T3 | kill worker; restart Postgres; pause LocalStack; invariants must hold |

Not measured here, stated as analysis only: real Lambda concurrency limits (LocalStack does not enforce them).

`load/results/` is gitignored; only the summarised table with run ids is tracked.
