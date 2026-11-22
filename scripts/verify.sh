#!/usr/bin/env bash
# The done-check. Deliberately fails until S10: a verify that passes without
# checking anything is worse than none.
#
# TODO(you, S10): exit 0 only after ALL of these, writing verify-report/summary.md:
#   1. make lint && make test            (unit + integration)
#   2. make up                           (compose healthy)
#   3. seeded 100k-event run -> load/reconcile.py passes (invariant 6)
#   4. duplicate race: 100 parallel same key -> exactly 1 ledger row
#   5. terraform validate / plan against LocalStack
set -euo pipefail
echo "verify: not implemented (S10)" >&2
exit 1
