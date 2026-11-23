#!/usr/bin/env bash
# Preflight: fail early, before anything is pulled or started.
set -uo pipefail
fail=0
need() { command -v "$1" >/dev/null 2>&1 || { echo "MISSING tool: $1"; fail=1; }; }
need docker; need uv; need python3
# Not checked yet: docker daemon reachable, ports 5432 and 4566 free, disk space, image tags
# resolving, and printing CPUs and memory (every benchmark run records them).
[ "$fail" -eq 0 ] && echo "preflight ok" || { echo "preflight FAILED"; exit 1; }
