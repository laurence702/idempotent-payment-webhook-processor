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
| `verify-race` `20261203T133632Z-0b9853a` | `make verify`: 100 parallel requests for one event | `--events 1 --unique 1` | 8 CPUs / 16 GB RAM | All 100 answered 200 | PASS (`ledger=1`, drain `0.298 s`) |
| `verify-load` `20261203T133632Z-0b9853a` | `make verify`: `duplicates.js`, 800 RPS for 130 s (103,597 reqs) | `--events 100000 --unique 1000` | 8 CPUs / 16 GB RAM | 0 failed requests, p95 3.36 ms, 404 dropped iterations | PASS (`ledger=1000`, drain `0.012 s`) |
| `verify-mixed` `20261203T133632Z-0b9853a` | `make verify`: mixed stream, concurrency 25 | `--events 1000 --unique 500 --malformed-pct 10 --conflict-pct 5` | 8 CPUs / 16 GB RAM | Every request got its expected status | PASS (`ledger=500`, `quarantine=150`, drain `0.015 s`) |
| `verify-race` `20261204T013336Z-2fd085f` | `make verify`: 100 parallel requests for one event | `--events 1 --unique 1` | 8 CPUs / 16 GB RAM | All 100 answered 200 | PASS (`ledger=1`, drain `0.014 s`) |
| `verify-load` `20261204T013336Z-2fd085f` | `make verify`: `duplicates.js`, 800 RPS for 130 s (104,001 reqs) | `--events 100000 --unique 1000` | 8 CPUs / 16 GB RAM | 0 failed requests, p95 2.46 ms, no dropped iterations reported | PASS (`ledger=1000`, drain `0.008 s`) |
| `verify-mixed` `20261204T013336Z-2fd085f` | `make verify`: mixed stream, concurrency 25 | `--events 1000 --unique 500 --malformed-pct 10 --conflict-pct 5` | 8 CPUs / 16 GB RAM | Every request got its expected status | PASS (`ledger=500`, `quarantine=150`, drain `0.007 s`) |

In the `verify-load` rows the request count comes from the k6 duration (`ceil(100000 / 800) + 5` = 130 s),
not from the number of events generated.
