// S9: unique events, ramp until something breaks. Goal: find THIS machine's saturation point.
//
// TODO(you):
//  - read load/results/<run_id>/events.ndjson via SharedArray; each iteration posts the next
//    pre-signed event (signatures from the generator; no signing cost in the hot loop, but
//    note the timestamp tolerance: pre-signed events go stale. How do you handle that?
//    Either sign in k6 at send time, or generate with a wide tolerance for the load config
//    ONLY. Decide, and record which one in the run notes.)
//  - 'ramping-arrival-rate' stages: warm-up, step up (e.g. +500 rps each 2 min), hold, spike
//    (0 -> target in 30 s), recovery. preAllocatedVUs/maxVUs sized so k6 itself is not the limit
//    (watch the dropped_iterations metric: if it is > 0 you measured k6, not the system).
//  - what to watch beside latency: pool in-use, 503 rate, Postgres CPU, outbox lag, DLQ depth.
//  - saturation = first stage where p95 or error rate crosses the threshold. Report that
//    stage's rps with the machine spec. Do not extrapolate past it.
