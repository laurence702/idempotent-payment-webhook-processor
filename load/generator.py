"""S9: deterministic event generator AND the source of truth for the oracle."""

# CLI: python load/generator.py --seed 42 --events 100000 --unique 100000 --malformed-pct 0 \
#          --duplicate-of <event_id|none> --out load/results/<run_id>/
#
# Unit note: the parameter is `--events` (the unit this project counts). Never label a
# number "transactions" unless the code's unit is transactions (see AGENTS.md).
#
# 1. rng = random.Random(seed)        # ONE rng, no global random, no time-based ids:
#                                     # same seed must give byte-identical output
# 2. for i in range(events): build a PaymentEvent dict with event_id f"evt_{seed}_{i}",
#    integer amount_minor from rng, account from a fixed pool, fixed currency set.
# 3. sign each with the shared secret (read from env) using a signer INDEPENDENT of src/.
# 4. write events.ndjson (what k6 / boto3 replays) and expected.json:
#        { "unique_valid_events": N, "expected_total_minor": SUM, "malformed": M,
#          "duplicates_sent": D, "run_id": "...", "seed": 42 }
#    expected.json is the oracle's input. It must never be derived from the system under test.
# 5. malformed injection: bad JSON, float amount, missing field, wrong signature, each counted
#    in expected.json so the oracle can assert they were rejected/quarantined, not applied.
