#!/usr/bin/env bash
# Preflight: fail early, before anything is pulled or started.
set -uo pipefail
fail=0
need() { command -v "$1" >/dev/null 2>&1 || { echo "MISSING tool: $1"; fail=1; }; }
need docker; need uv; need python3
# TODO(S0/S9): also check
#   - docker daemon reachable (`docker info`)
#   - ports 5432 and 4566 free (lsof -i :PORT)
#   - free disk >= N GB and docker memory limit; print CPUs and memory,
#     because every benchmark run records them (AGENTS.md: record the setup with every run)
#   - pinned image tags resolve (docker manifest inspect <image>)
[ "$fail" -eq 0 ] && echo "preflight ok" || { echo "preflight FAILED"; exit 1; }
