"""S9, not implemented yet: the oracle. Compares the database with the generator's expected.json.

Waits for the outbox, the queue and the DLQ to drain (a timeout is a failure, and the drain time
is the ingest-to-ledger lag), then checks: ledger row count and summed minor units against the
expected values, no (provider, event_id) applied twice, quarantine count against the injected
malformed and conflicting events, no unpublished outbox rows, no inbox rows stuck in 'received',
and no ledger rows outside the generated set. Exit code 0 only if all hold.
"""
