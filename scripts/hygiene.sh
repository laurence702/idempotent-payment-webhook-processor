#!/usr/bin/env bash
# Publish-safety gate: nothing private or secret-shaped is tracked, in files or in history.
set -uo pipefail
status=0

echo "tracked files that must never be tracked (only *.example allowed):"
private='profiles\.yml$|\.env|CENTRAL_MEMORY|HANDOFF|HANDOVER|prompt|scratch|\.pem$|\.key$|\.p12$|\.pfx$|\.tfstate|\.tfvars|\.tfplan$|AGENTS\.local|CLAUDE\.local|docs/social|docs/postman|\.databrickscfg'
bad=$(git ls-files | grep -Ei "$private" | grep -v '\.example$' || true)
if [ -n "$bad" ]; then echo "$bad"; status=1; else echo "  none"; fi

echo "private paths anywhere in history (incl. deleted files):"
old=$(git log --branches --name-only --format= | sort -u | grep -Ei "$private" | grep -v '\.example$' || true)
if [ -n "$old" ]; then echo "$old"; status=1; else echo "  none"; fi

echo "commit authors and committers not on a noreply address:"
who=$(git log --branches --format='%ae%n%ce' | sort -u | grep -v '@users\.noreply\.github\.com$' || true)
if [ -n "$who" ]; then echo "$who"; status=1; else echo "  none"; fi

echo "secret-shaped strings in tracked files and history:"
revs=$(git rev-list --branches 2>/dev/null || true)
if [ -n "$revs" ]; then
  # shellcheck disable=SC2086
  hits=$(git grep -nEi 'AKIA[0-9A-Z]{16}|BEGIN .*PRIVATE KEY|cloud\.databricks\.com|[a-z0-9-]+\.rds\.amazonaws\.com|password[[:space:]]*[:=][[:space:]]*[^<$[:space:]]|token[[:space:]]*[:=][[:space:]]*[^<$[:space:]]' $revs -- . ':!*.example' ':!scripts/hygiene.sh' ':!uv.lock' || true)
  if [ -n "$hits" ]; then echo "$hits" | head -20; status=1; else echo "  none"; fi
else
  echo "  (no commits yet)"
fi

[ "$status" -eq 0 ] && echo "hygiene ok" || echo "hygiene FAILED: review every hit"
exit "$status"
