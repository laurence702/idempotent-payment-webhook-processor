#!/usr/bin/env bash
# Preflight: fail early, before anything is pulled or started.
set -uo pipefail
fail=0
need() { command -v "$1" >/dev/null 2>&1 || { echo "MISSING tool: $1"; fail=1; }; }
need docker
need uv
need python3

if command -v docker >/dev/null 2>&1; then
  if ! docker info >/dev/null 2>&1; then
    echo "ERROR: docker daemon is not reachable"
    fail=1
  fi
fi

if [ -f docker-compose.yml ]; then
  bad_tags=$(grep -E '^\s*image:' docker-compose.yml | grep -E ':latest([[:space:]]|$)|^[^:]+:[^:]+$' || true)
  if [ -n "$bad_tags" ]; then
    echo "ERROR: unpinned or :latest image tag in docker-compose.yml:"
    echo "$bad_tags"
    fail=1
  fi
fi

if command -v sysctl >/dev/null 2>&1 && [ "$(uname -s)" = "Darwin" ]; then
  cpus=$(sysctl -n hw.ncpu 2>/dev/null || echo "unknown")
  mem_bytes=$(sysctl -n hw.memsize 2>/dev/null || echo 0)
  mem_gb=$(( mem_bytes / 1024 / 1024 / 1024 ))
  echo "host: ${cpus} CPUs, ${mem_gb} GB RAM"
elif [ -r /proc/meminfo ]; then
  cpus=$(nproc 2>/dev/null || echo "unknown")
  mem_kb=$(awk '/MemTotal/ {print $2}' /proc/meminfo)
  mem_gb=$(( mem_kb / 1024 / 1024 ))
  echo "host: ${cpus} CPUs, ${mem_gb} GB RAM"
fi

[ "$fail" -eq 0 ] && echo "preflight ok" || { echo "preflight FAILED"; exit 1; }
