"""S9: the oracle. Compares the database to expected.json. Exit 0 only if all hold."""

# CLI: python load/reconcile.py --expected load/results/<run_id>/expected.json
#
# Wait for quiescence first: outbox unpublished == 0, SQS visible+in-flight == 0, DLQ == 0
# (or equal to the expected poison count). Timeout => FAIL, not skip. Record drain time:
# it is the ingest-to-ledger lag figure.
#
# Checks (each prints PASS/FAIL with both numbers):
#   1. count(ledger_entries) == expected.unique_valid_events
#   2. sum(amount_minor) == expected.expected_total_minor       (money matched, not only rows)
#   3. count(distinct (provider,event_id)) in ledger == count(ledger)   (no double effect)
#   4. count(webhook_inbox) == unique_valid_events + (events accepted at edge then poisoned)
#   5. count(quarantine) == expected.malformed (+ payload conflicts injected)
#   6. no outbox row unpublished, no inbox row stuck in 'received'
#   7. zero ledger rows whose event_id is not in the generator's set (nothing invented)
#
# Output: load/results/<run_id>/oracle.json with the numbers; exit code 0/1.
# The benchmark table in docs/benchmarks.md cites run_id, CPUs, memory, events, and verdict.
