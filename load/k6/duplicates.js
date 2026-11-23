// S9, not written yet: the same webhook sent many times concurrently.
// Open-model arrival rate (a closed VU loop slows down with the server and hides latency).
// Fresh timestamp and signature per request, same body and event_id, as in a provider retry
// storm. Variant A: 100k requests with one event_id, expecting 1 ledger row. Variant B: 1M
// requests over 1,000 event_ids, expecting 1,000 rows. Every duplicate must still answer 2xx.
