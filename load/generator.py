"""S9, not implemented yet: deterministic signed-event generator and source of truth for the oracle.

Planned CLI: --seed, --events, --unique, --malformed-pct, --out. The unit is events, as in the
rest of the project. One seeded RNG and no clock-based ids, so a seed gives byte-identical
output. Signing uses its own HMAC code, not src/, and expected.json (unique events, expected
total in minor units, malformed and duplicate counts) is computed from the generated set,
never from the system under test.
"""
