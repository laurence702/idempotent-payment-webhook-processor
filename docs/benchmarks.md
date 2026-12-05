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
| `s9-chaos-kill-worker` (`ee77102`) | `duplicates.js` 100 RPS + `SIGKILL` worker mid-run, 10% malformed, 5% conflict | `--events 1000 --unique 500 --malformed-pct 10 --conflict-pct 5` | 8 CPUs / 16 GB RAM | All 1,501 requests answered as expected (corrected 2026-12-05: this row said 1,000, which is the `--events` value); worker recovered on restart | PASS (`ledger=500`, `quarantine=150`, drain `18.161 s`) |
| `verify-race` `20261203T133632Z-0b9853a` | `make verify`: 100 parallel requests for one event | `--events 1 --unique 1` | 8 CPUs / 16 GB RAM | All 100 answered 200 | PASS (`ledger=1`, drain `0.298 s`) |
| `verify-load` `20261203T133632Z-0b9853a` | `make verify`: `duplicates.js`, 800 RPS for 130 s (103,597 reqs) | `--events 100000 --unique 1000` | 8 CPUs / 16 GB RAM | 0 failed requests, p95 3.36 ms, 404 dropped iterations | PASS (`ledger=1000`, drain `0.012 s`) |
| `verify-mixed` `20261203T133632Z-0b9853a` | `make verify`: mixed stream, concurrency 25 | `--events 1000 --unique 500 --malformed-pct 10 --conflict-pct 5` | 8 CPUs / 16 GB RAM | Every request got its expected status | PASS (`ledger=500`, `quarantine=150`, drain `0.015 s`) |
| `verify-race` `20261204T013336Z-2fd085f` | `make verify`: 100 parallel requests for one event | `--events 1 --unique 1` | 8 CPUs / 16 GB RAM | All 100 answered 200 | PASS (`ledger=1`, drain `0.014 s`) |
| `verify-load` `20261204T013336Z-2fd085f` | `make verify`: `duplicates.js`, 800 RPS for 130 s (104,001 reqs) | `--events 100000 --unique 1000` | 8 CPUs / 16 GB RAM | 0 failed requests, p95 2.46 ms, no dropped iterations reported | PASS (`ledger=1000`, drain `0.008 s`) |
| `verify-mixed` `20261204T013336Z-2fd085f` | `make verify`: mixed stream, concurrency 25 | `--events 1000 --unique 500 --malformed-pct 10 --conflict-pct 5` | 8 CPUs / 16 GB RAM | Every request got its expected status | PASS (`ledger=500`, `quarantine=150`, drain `0.007 s`) |
| `s11-pgbench-on-conflict` (`a94d3e6`) | `pgbench -n -c 50 -j 4 -T 10` (`on_conflict.sql`, keyspaces 1 / 1k / 10M) | N/A (10s each) | 8 CPUs / 16 GB RAM | 10,174 / 9,593 / 6,555 TPS; avg 4.92 / 5.21 / 7.63 ms; 0 failures | N/A (DB microbench) |
| `s11-pgbench-select-insert` (`a94d3e6`) | same, `select_insert.sql` | N/A (10s each) | 8 CPUs / 16 GB RAM | `unique_violation` aborted 49 of 50 clients at 1 key and 31 at 1k; 5,487 TPS at 10M | Failed under contention |
| `s11-pgbench-advisory-lock` (`a94d3e6`) | same, `advisory_lock.sql` | N/A (10s each) | 8 CPUs / 16 GB RAM | 2,055 / 7,257 / 5,078 TPS; avg 24.33 / 6.89 / 9.85 ms; 0 failures | N/A (DB microbench) |
| `s11-dup-10k` (`a94d3e6`) | `duplicates.js` 250 RPS over 100 unique keys (6,251 reqs) | `--events 100 --unique 100` | 8 CPUs / 16 GB RAM | 0% errors, 0 dropped, p95 8.89 ms, avg 6.04 ms | PASS (`ledger=100`, drain `0.021 s`) |
| `s11-ramp-unique` (`a94d3e6`) | `ramp.js` 25->50->100->200->400 RPS (5,624 reqs) | `--events 5624 --unique 5624` | 8 CPUs / 16 GB RAM | 0% errors, 0 dropped, p95 9.03 ms, avg 4.18 ms | PASS (`ledger=5624`, drain `0.784 s`) |
| `s11-sat-ramp` (`a94d3e6`) | `ramp.js` ramping 100->300->600->900->1200 RPS, 10 s per stage (24,497 reqs, 1 uvicorn worker) | `--events 24497 --unique 24497` | 8 CPUs / 16 GB RAM | 0% errors, 0 dropped, p95 21.10 ms, avg 6.90 ms | PASS (`ledger=24497`, drain `39.505 s`) |
| `s11-chaos-kill-worker-relay` (`a94d3e6`) | `duplicates.js` 100 RPS + `SIGKILL` of worker and relay mid-run, 10% malformed, 5% conflict (1,500 reqs) | `--events 1000 --unique 500 --malformed-pct 10 --conflict-pct 5` | 8 CPUs / 16 GB RAM | All 1,500 requests answered as expected (the 150 refusals are intended 400 / 409); both processes restarted | PASS (`ledger=500`, `quarantine=150`, drain `21.335 s`) |
| `verify-race` `20261205T070225Z-a94d3e6` | `make verify`: 100 parallel requests for one event | `--events 1 --unique 1` | 8 CPUs / 16 GB RAM | All 100 answered 200 | PASS (`ledger=1`, drain `0.014 s`) |
| `verify-load` `20261205T070225Z-a94d3e6` | `make verify`: `duplicates.js`, 800 RPS for 130 s (103,937 reqs) | `--events 100000 --unique 1000` | 8 CPUs / 16 GB RAM | 0 failed requests, p95 2.62 ms, 63 dropped iterations | PASS (`ledger=1000`, drain `0.007 s`) |
| `verify-mixed` `20261205T070225Z-a94d3e6` | `make verify`: mixed stream, concurrency 25 | `--events 1000 --unique 500 --malformed-pct 10 --conflict-pct 5` | 8 CPUs / 16 GB RAM | Every request got its expected status | PASS (`ledger=500`, `quarantine=150`, drain `0.017 s`) |

In the `verify-load` rows the request count comes from the k6 duration (`ceil(100000 / 800) + 5` = 130 s),
not from the number of events generated.

A "dropped iteration" is a request k6 never sent because no virtual user was free. It is not a lost event.
