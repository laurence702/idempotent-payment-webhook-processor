#!/usr/bin/env bash
# Publish-safety gate: nothing private or secret-shaped is tracked, in files or in history.
set -uo pipefail
status=0

echo "tracked files that must never be tracked (only *.example allowed):"
bad=$(git ls-files | grep -Ei 'profiles\.yml$|\.env|CENTRAL_MEMORY|HANDOFF|HANDOVER|prompt|scratch|\.pem$|\.key$|\.tfstate|AGENTS\.local|CLAUDE\.local|docs/social' | grep -v '\.example$' || true)
if [ -n "$bad" ]; then echo "$bad"; status=1; else echo "  none"; fi

echo "secret-shaped strings in tracked files and history:"
revs=$(git rev-list --branches 2>/dev/null || true)
if [ -n "$revs" ]; then
  # shellcheck disable=SC2086
  hits=$(git grep -nEi 'AKIA[0-9A-Z]{16}|BEGIN .*PRIVATE KEY|cloud\.databricks\.com|[a-z0-9-]+\.rds\.amazonaws\.com|password\s*[:=]\s*[^<[:space:]]|token\s*[:=]\s*[^<[:space:]]' $revs -- . ':!*.example' ':!scripts/hygiene.sh' ':!uv.lock' || true)
  if [ -n "$hits" ]; then echo "$hits" | head -20; status=1; else echo "  none"; fi
else
  echo "  (no commits yet)"
fi

[ "$status" -eq 0 ] && echo "hygiene ok" || echo "hygiene FAILED: review every hit"
exit "$status"
