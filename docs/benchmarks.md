# Benchmarks

Only numbers from recorded runs belong here. Each row needs: run id, scenario, events (the
`--events` parameter), CPUs and memory profile, commit, and the oracle verdict.

| Run id | Scenario | Events | CPUs / memory | Result | Oracle |
|---|---|---|---|---|---|
| `s9-pgbench-on-conflict` | `pgbench -n -c 50 -j 4 -T 10` (`on_conflict.sql`, keyspaces 1 / 1k / 10M) | N/A (10s each) | 8 CPUs / 16 GB RAM | 9,219 / 6,981 / 5,672 TPS; avg 5.42 / 7.16 / 8.82 ms; 0 failures | N/A (DB microbench) |
| `s9-pgbench-select-insert` | `pgbench -n -c 50 -j 4 -T 10` (`select_insert.sql`, keyspaces 1 / 1k / 10M) | N/A (10s each) | 8 CPUs / 16 GB RAM | Aborted (`unique_violation`) at keyspaces 1 & 1k; 5,023 TPS at 10M | Failed under contention |
| `s9-pgbench-advisory-lock` | `pgbench -n -c 50 -j 4 -T 10` (`advisory_lock.sql`, keyspaces 1 / 1k / 10M) | N/A (10s each) | 8 CPUs / 16 GB RAM | 2,163 / 6,564 / 3,847 TPS; avg 23.11 / 7.62 / 13.00 ms; 0 failures | N/A (DB microbench) |
| `s9-dup-10k` (`ee77102`) | `duplicates.js` 250 RPS over 100 unique keys (6,251 reqs) | `--events 100 --unique 100` | 8 CPUs / 16 GB RAM | 0% errors, 0 dropped, p95 12.79 ms, avg 5.70 ms | PASS (`ledger=100`, drain `0.019 s`) |
| `s9-ramp-unique` (`ee77102`) | `ramp.js` 25->50->100->200->400 RPS (5,624 reqs) | `--events 5624 --unique 5624` | 8 CPUs / 16 GB RAM | 0% errors, 0 dropped, p95 10.01 ms, avg 4.36 ms | PASS (`ledger=5624`, drain `0.024 s`) |
| `s9-sat-ramp` (`ee77102`) | `ramp.js` 100->300->600->900->1200 RPS (24,342 reqs, 1 uvicorn worker) | `--events 24342 --unique 24342` | 8 CPUs / 16 GB RAM | 0% errors, 156 dropped at 1200 RPS stage, p95 88.59 ms | PASS (`ledger=24342`, drain `34.881 s`) |
| `s9-chaos-kill-worker` (`ee77102`) | `duplicates.js` 100 RPS + `SIGKILL` worker mid-run, 10% malformed, 5% conflict | `--events 1000 --unique 500 --malformed-pct 10 --conflict-pct 5` | 8 CPUs / 16 GB RAM | All 1,000 requests answered as expected; worker recovered on restart | PASS (`ledger=500`, `quarantine=150`, drain `18.161 s`) |
