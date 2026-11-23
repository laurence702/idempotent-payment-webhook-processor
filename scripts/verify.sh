#!/usr/bin/env bash
# The done-check. Fails until S10 so it cannot pass without checking anything. S10 will run lint
# and tests, bring up compose, run a seeded 100k-event load through load/reconcile.py, race 100
# parallel requests on one key, and validate terraform against LocalStack, then write
# verify-report/summary.md.
set -euo pipefail
echo "verify: not implemented (S10)" >&2
exit 1
