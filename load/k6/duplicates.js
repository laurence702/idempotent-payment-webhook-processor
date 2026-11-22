// S9: same webhook many times, concurrently. Goal: idempotency holds at scale.
//
// TODO(you):
//  - import { hmac } from 'k6/crypto'; sign `${t}.${body}` per request (fresh t each time,
//    same body + same event_id: that is exactly a provider retry storm).
//  - scenario: 'constant-arrival-rate' or 'ramping-arrival-rate' (open model; a closed
//    'vus' loop slows down when the server slows, hiding the latency you came to measure).
//  - variant A: 100k requests, ONE event_id.   Oracle: exactly 1 ledger row.
//  - variant B: 1M requests over 1,000 event_ids. Oracle: exactly 1,000 ledger rows.
//  - thresholds: http_req_duration p(95) < <your number>, rate of non-2xx == 0 for DUPLICATE
//    responses (a duplicate must still be 200), http_req_failed < <your number>.
//  - record run id + CPUs + memory with the result; do not eyeball the numbers.
