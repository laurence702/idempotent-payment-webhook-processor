#!/usr/bin/env bash
# Done-check: exits 0 only on a real end-to-end pass and writes verify-report/summary.md.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

REPORT_DIR="verify-report"
mkdir -p "$REPORT_DIR/race-1" "$REPORT_DIR/load-100k" "$REPORT_DIR/mixed-1k"

RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)-$(git rev-parse --short HEAD)"
RUN_DIR="$REPORT_DIR/runs/$RUN_ID"
TREE_STATE=clean
[ -z "$(git status --porcelain)" ] || TREE_STATE=dirty
mkdir -p "$REPORT_DIR/runs"
mkdir "$RUN_DIR"
# Latest-run artifacts are removed so a failed run never archives an earlier run's results.
rm -f "$REPORT_DIR"/summary.md "$REPORT_DIR"/k6-100k* "$REPORT_DIR"/*.log

# One record per run, passed or failed; existing records are never overwritten.
archive_run() {
  local rc=$1 f result=FAIL
  [ "$rc" -eq 0 ] && result=PASS
  for f in "$REPORT_DIR"/summary.md "$REPORT_DIR"/k6-100k* "$REPORT_DIR"/*.log; do
    [ -f "$f" ] && cp "$f" "$RUN_DIR/"
  done
  printf 'run_id=%s\nresult=%s\nexit_code=%s\ncommit=%s\ntree=%s\n%s\n' \
    "$RUN_ID" "$result" "$rc" "$(git rev-parse --short HEAD)" "$TREE_STATE" \
    "${HOST_LINE:-host: unknown}" >"$RUN_DIR/run.txt"
  echo "run record -> $RUN_DIR ($result)"
}

PIDS=()
cleanup() {
  local rc=$?
  for pid in "${PIDS[@]:-}"; do
    if kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  archive_run "$rc"
}
trap cleanup EXIT

if [ ! -f .env ]; then
  echo "ERROR: .env not found; run 'make bootstrap' first" >&2
  exit 1
fi

set -a
# shellcheck disable=SC1091
. ./.env
set +a

SECRET="${WEBHOOK_SECRETS%%,*}"
if [ -z "$SECRET" ]; then
  echo "ERROR: WEBHOOK_SECRETS is empty in .env" >&2
  exit 1
fi

echo "==> 1/8 preflight"
PREFLIGHT_OUT=$(./scripts/preflight.sh)
echo "$PREFLIGHT_OUT"
HOST_LINE=$(echo "$PREFLIGHT_OUT" | grep '^host:' || echo "host: unknown")

for tool in k6 terraform; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "ERROR: $tool is required for make verify" >&2
    exit 1
  fi
done

echo "==> 2/8 lint & fast unit tests"
make lint
TEST_FAST_OUT=$(make test-fast)
echo "$TEST_FAST_OUT"
FAST_SUMMARY=$(echo "$TEST_FAST_OUT" | grep -E 'passed' | tail -1 || true)

echo "==> 3/8 docker compose up & migrate"
make up
make migrate

echo "==> 4/8 integration tests"
TEST_INT_OUT=$(make test)
echo "$TEST_INT_OUT"
INT_SUMMARY=$(echo "$TEST_INT_OUT" | grep -E 'passed' | tail -1 || true)

echo "==> 5/8 terraform check against LocalStack"
TF_OUT=$(make tf-check)
echo "$TF_OUT"
TF_SUMMARY=$(echo "$TF_OUT" | grep -E 'passed' | tail -1 || true)

reset_state() {
  PYTHONPATH=src uv run python - <<'PY'
import boto3
import psycopg
from webhook_processor.config import Settings

s = Settings()
with psycopg.connect(s.database_url, autocommit=True) as conn:
    conn.execute("TRUNCATE webhook_inbox, outbox, ledger_entries, quarantine RESTART IDENTITY CASCADE")

sqs = boto3.client(
    "sqs",
    endpoint_url=s.aws_endpoint_url,
    region_name=s.aws_default_region,
    aws_access_key_id=s.aws_access_key_id,
    aws_secret_access_key=s.aws_secret_access_key,
)
for name in (s.queue_name, s.dlq_name):
    try:
        url = sqs.get_queue_url(QueueName=name)["QueueUrl"]
        sqs.purge_queue(QueueUrl=url)
    except Exception:
        pass
PY
}

start_stack() {
  PYTHONPATH=src uv run uvicorn --factory webhook_processor.receiver:create_app \
    --app-dir src --host 127.0.0.1 --port 8000 --log-level warning \
    >"$REPORT_DIR/receiver.log" 2>&1 &
  PIDS+=($!)

  PYTHONPATH=src uv run python -m webhook_processor.relay \
    >"$REPORT_DIR/relay.log" 2>&1 &
  PIDS+=($!)

  PYTHONPATH=src uv run python -m webhook_processor.worker \
    >"$REPORT_DIR/worker.log" 2>&1 &
  PIDS+=($!)

  for _ in $(seq 1 60); do
    if curl -sf http://127.0.0.1:8000/readyz >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  echo "ERROR: receiver /readyz did not become ready" >&2
  return 1
}

echo "==> 6/8 race 100 parallel requests on 1 key"
reset_state
start_stack

PYTHONPATH=. uv run python -m load.generator \
  --seed 101 --events 1 --unique 1 --malformed-pct 0 --conflict-pct 0 \
  --out "$REPORT_DIR/race-1"

PYTHONPATH=. uv run python - <<'PY'
import asyncio, json, os, time
from pathlib import Path
import httpx
from load.generator import sign_payload

secret = os.environ["WEBHOOK_SECRETS"].split(",")[0]
line = Path("verify-report/race-1/events.jsonl").read_text().strip()
body = json.loads(line)["body"].encode()

async def main():
    async with httpx.AsyncClient(timeout=15.0) as client:
        async def send_one():
            sig = sign_payload(body, secret, int(time.time()))
            r = await client.post(
                "http://127.0.0.1:8000/webhooks/stripe",
                content=body,
                headers={"Content-Type": "application/json", "Stripe-Signature": sig},
            )
            assert r.status_code == 200, f"unexpected {r.status_code}: {r.text}"
        await asyncio.gather(*(send_one() for _ in range(100)))

asyncio.run(main())
PY

RACE_JSON=$(PYTHONPATH=src:. uv run python -m load.reconcile \
  --expected "$REPORT_DIR/race-1/expected.json" --timeout 30)
echo "$RACE_JSON"

echo "==> 7/8 seeded 100k-event load + mixed 1k stream"
reset_state
PYTHONPATH=. uv run python -m load.generator \
  --seed 102 --events 100000 --unique 1000 --malformed-pct 0 --conflict-pct 0 \
  --out "$REPORT_DIR/load-100k"

EVENTS_FILE="$ROOT_DIR/$REPORT_DIR/load-100k/events.jsonl" \
WEBHOOK_SECRET="$SECRET" \
TOTAL_REQUESTS=100000 \
RPS=800 \
TARGET_URL="http://127.0.0.1:8000/webhooks/stripe" \
k6 run --summary-export "$REPORT_DIR/k6-100k-summary.json" load/k6/duplicates.js \
  | tee "$REPORT_DIR/k6-100k.log"

LOAD_100K_JSON=$(PYTHONPATH=src:. uv run python -m load.reconcile \
  --expected "$REPORT_DIR/load-100k/expected.json" --timeout 60)
echo "$LOAD_100K_JSON"

reset_state
PYTHONPATH=. uv run python -m load.generator \
  --seed 103 --events 1000 --unique 500 --malformed-pct 10 --conflict-pct 5 \
  --out "$REPORT_DIR/mixed-1k"

PYTHONPATH=. uv run python - <<'PY'
import asyncio, json, os, time
from pathlib import Path
import httpx
from load.generator import sign_payload

secret = os.environ["WEBHOOK_SECRETS"].split(",")[0]
items = [json.loads(line) for line in Path("verify-report/mixed-1k/events.jsonl").read_text().splitlines() if line.strip()]

async def main():
    sem = asyncio.Semaphore(25)
    async with httpx.AsyncClient(timeout=15.0) as client:
        async def send_item(item):
            async with sem:
                raw = item["body"].encode()
                sig = sign_payload(raw, secret, int(time.time()))
                r = await client.post(
                    "http://127.0.0.1:8000/webhooks/stripe",
                    content=raw,
                    headers={"Content-Type": "application/json", "Stripe-Signature": sig},
                )
                expected = 400 if item["kind"] == "malformed" else (409 if item["kind"] == "conflict" else 200)
                assert r.status_code == expected, f"kind={item['kind']} got {r.status_code}: {r.text}"
        await asyncio.gather(*(send_item(it) for it in items))

asyncio.run(main())
PY

MIXED_1K_JSON=$(PYTHONPATH=src:. uv run python -m load.reconcile \
  --expected "$REPORT_DIR/mixed-1k/expected.json" --timeout 30)
echo "$MIXED_1K_JSON"

echo "==> 8/8 hygiene"
make hygiene

GIT_SHA=$(git rev-parse --short HEAD)
GIT_BRANCH=$(git rev-parse --abbrev-ref HEAD)
RUN_TS=$(date -u +"%Y-%m-%dT%H:%M:%SZ")

PYTHONPATH=. uv run python - <<PY > "$REPORT_DIR/summary.md"
import json
from pathlib import Path

k6 = json.loads(Path("verify-report/k6-100k-summary.json").read_text())
race = json.loads("""$RACE_JSON""")
load100k = json.loads("""$LOAD_100K_JSON""")
mixed1k = json.loads("""$MIXED_1K_JSON""")

reqs = k6["metrics"]["http_reqs"]["count"]
p95 = k6["metrics"]["http_req_duration"]["p(95)"]
fail_rate = k6["metrics"]["http_req_failed"]["value"]

print(f"""# Verification Summary

- Run id: \`$RUN_ID\` (tree $TREE_STATE)
- Timestamp (UTC): $RUN_TS
- Branch / Commit: \`$GIT_BRANCH\` (\`$GIT_SHA\`)
- Environment: $HOST_LINE

| Check | Result | Details |
|---|---|---|
| \`make preflight\` | PASS | Tools, Docker daemon, pinned tags |
| \`make lint\` | PASS | ruff check + format clean |
| \`make test-fast\` | PASS | $FAST_SUMMARY |
| \`make test\` | PASS | $INT_SUMMARY |
| \`make tf-check\` | PASS | $TF_SUMMARY |
| Race 100x on 1 key | PASS | ledger={race["ledger_count"]}, drain={race["drain_seconds"]}s |
| Load 100k (\`duplicates.js\`, 800 RPS) | PASS | reqs={int(reqs)}, p95={p95:.2f} ms, fail_rate={fail_rate:.4f}, ledger={load100k["ledger_count"]}, drain={load100k["drain_seconds"]}s |
| Mixed 1k (10% malformed, 5% conflict) | PASS | ledger={mixed1k["ledger_count"]}, quarantine={mixed1k["quarantine_count"]}, drain={mixed1k["drain_seconds"]}s |
| \`make hygiene\` | PASS | No private paths, non-noreply authors, or secrets |
""")
PY

echo "verify ok -> $REPORT_DIR/summary.md"
