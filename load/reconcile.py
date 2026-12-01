"""Reconciliation oracle: compares Postgres and SQS state against expected.json.

Waits for the outbox, SQS queue and DLQ to drain, then verifies every invariant:
ledger row count and minor-unit sums (overall and per currency), zero duplicate
(provider, event_id) applications, quarantine count, no stuck inbox/outbox rows,
and no ledger rows outside the generated event set.
"""

import argparse
import json
import os
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import boto3
import psycopg


@dataclass(frozen=True)
class ReconcileReport:
    ok: bool
    drain_seconds: float
    failures: list[str]
    ledger_count: int
    ledger_total_minor: int
    quarantine_count: int
    inbox_received: int
    outbox_unpublished: int
    queue_depth: int | None
    dlq_depth: int | None


def _read_env_file(path: Path = Path(".env")) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        values[key.strip()] = val.strip().strip('"').strip("'")
    return values


def _resolve_setting(cli_val: str | None, env_key: str, dotenv: dict[str, str]) -> str | None:
    if cli_val is not None:
        return cli_val
    return os.environ.get(env_key) or dotenv.get(env_key)


def _make_sqs(endpoint_url: str | None, region: str, key: str | None, secret: str | None) -> Any:
    return boto3.client(
        "sqs",
        endpoint_url=endpoint_url,
        region_name=region,
        aws_access_key_id=key,
        aws_secret_access_key=secret,
    )


def _queue_depth(sqs: Any, queue_url: str) -> int:
    attrs = sqs.get_queue_attributes(
        QueueUrl=queue_url,
        AttributeNames=[
            "ApproximateNumberOfMessages",
            "ApproximateNumberOfMessagesNotVisible",
        ],
    )["Attributes"]
    return int(attrs["ApproximateNumberOfMessages"]) + int(
        attrs["ApproximateNumberOfMessagesNotVisible"]
    )


def wait_for_drain(
    conn: psycopg.Connection,
    *,
    sqs: Any | None = None,
    queue_url: str | None = None,
    dlq_url: str | None = None,
    timeout_seconds: float = 60.0,
    poll_interval_seconds: float = 0.25,
) -> tuple[bool, float, int, int, int | None, int | None]:
    """Poll until outbox, inbox('received'), and SQS queues are empty or timeout expires."""
    start = time.monotonic()
    deadline = start + timeout_seconds
    while True:
        outbox_unpublished = conn.execute(
            "SELECT count(*) FROM outbox WHERE published_at IS NULL"
        ).fetchone()[0]
        inbox_received = conn.execute(
            "SELECT count(*) FROM webhook_inbox WHERE status = 'received'"
        ).fetchone()[0]

        q_depth = _queue_depth(sqs, queue_url) if (sqs is not None and queue_url) else None
        d_depth = _queue_depth(sqs, dlq_url) if (sqs is not None and dlq_url) else None

        drained = (
            outbox_unpublished == 0
            and inbox_received == 0
            and (q_depth is None or q_depth == 0)
            and (d_depth is None or d_depth == 0)
        )
        elapsed = time.monotonic() - start
        if drained:
            return True, elapsed, outbox_unpublished, inbox_received, q_depth, d_depth
        if time.monotonic() >= deadline:
            return False, elapsed, outbox_unpublished, inbox_received, q_depth, d_depth
        time.sleep(poll_interval_seconds)


def reconcile(
    conn: psycopg.Connection,
    expected: dict,
    *,
    sqs: Any | None = None,
    queue_url: str | None = None,
    dlq_url: str | None = None,
    timeout_seconds: float = 60.0,
    poll_interval_seconds: float = 0.25,
) -> ReconcileReport:
    """Wait for drain and verify all database and queue invariants against expected.json."""
    drained, drain_seconds, outbox_unpub, inbox_recv, q_depth, d_depth = wait_for_drain(
        conn,
        sqs=sqs,
        queue_url=queue_url,
        dlq_url=dlq_url,
        timeout_seconds=timeout_seconds,
        poll_interval_seconds=poll_interval_seconds,
    )

    failures: list[str] = []
    if not drained:
        failures.append(
            f"drain timeout after {drain_seconds:.2f}s "
            f"(outbox_unpublished={outbox_unpub}, inbox_received={inbox_recv}, "
            f"queue_depth={q_depth}, dlq_depth={d_depth})"
        )

    provider = expected["provider"]
    ledger_count, ledger_total = conn.execute(
        "SELECT count(*), COALESCE(SUM(amount_minor), 0) FROM ledger_entries WHERE provider = %s",
        (provider,),
    ).fetchone()
    if ledger_count != expected["unique_events"]:
        failures.append(
            f"ledger_count={ledger_count} != expected unique_events={expected['unique_events']}"
        )
    if int(ledger_total) != expected["expected_total_minor"]:
        failures.append(
            f"ledger_total_minor={int(ledger_total)} != expected={expected['expected_total_minor']}"
        )

    dupes = conn.execute(
        "SELECT event_id, count(*) FROM ledger_entries "
        "WHERE provider = %s GROUP BY event_id HAVING count(*) > 1",
        (provider,),
    ).fetchall()
    if dupes:
        failures.append(f"duplicate ledger entries found: {dupes[:5]}")

    currency_rows = conn.execute(
        "SELECT currency, count(*), COALESCE(SUM(amount_minor), 0) "
        "FROM ledger_entries WHERE provider = %s GROUP BY currency",
        (provider,),
    ).fetchall()
    actual_counts = {str(cur).strip(): int(cnt) for cur, cnt, _ in currency_rows}
    actual_totals = {str(cur).strip(): int(tot) for cur, _, tot in currency_rows}
    for cur, exp_tot in expected["expected_totals_by_currency"].items():
        if actual_totals.get(cur, 0) != exp_tot:
            failures.append(
                f"currency {cur} total={actual_totals.get(cur, 0)} != expected={exp_tot}"
            )
    for cur, exp_cnt in expected["expected_counts_by_currency"].items():
        if actual_counts.get(cur, 0) != exp_cnt:
            failures.append(
                f"currency {cur} count={actual_counts.get(cur, 0)} != expected={exp_cnt}"
            )

    expected_ids = set(expected["event_ids"])
    actual_ids = {
        row[0]
        for row in conn.execute(
            "SELECT event_id FROM ledger_entries WHERE provider = %s", (provider,)
        ).fetchall()
    }
    unexpected_ids = actual_ids - expected_ids
    if unexpected_ids:
        failures.append(
            f"{len(unexpected_ids)} ledger rows outside generated set: {sorted(unexpected_ids)[:5]}"
        )
    missing_ids = expected_ids - actual_ids
    if missing_ids:
        failures.append(
            f"{len(missing_ids)} generated events missing from ledger: {sorted(missing_ids)[:5]}"
        )

    inbox_processed = conn.execute(
        "SELECT count(*) FROM webhook_inbox WHERE provider = %s AND status = 'processed'",
        (provider,),
    ).fetchone()[0]
    if inbox_processed != expected["unique_events"]:
        failures.append(
            f"inbox processed={inbox_processed} != expected={expected['unique_events']}"
        )

    quarantine_count = conn.execute(
        "SELECT count(*) FROM quarantine WHERE provider = %s", (provider,)
    ).fetchone()[0]
    if quarantine_count != expected["expected_quarantine_count"]:
        failures.append(
            f"quarantine_count={quarantine_count} != "
            f"expected={expected['expected_quarantine_count']}"
        )

    return ReconcileReport(
        ok=len(failures) == 0,
        drain_seconds=round(drain_seconds, 3),
        failures=failures,
        ledger_count=ledger_count,
        ledger_total_minor=int(ledger_total),
        quarantine_count=quarantine_count,
        inbox_received=inbox_recv,
        outbox_unpublished=outbox_unpub,
        queue_depth=q_depth,
        dlq_depth=d_depth,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--expected", type=Path, required=True)
    parser.add_argument("--database-url", default=None)
    parser.add_argument("--aws-endpoint-url", default=None)
    parser.add_argument("--queue-name", default=None)
    parser.add_argument("--dlq-name", default=None)
    parser.add_argument("--timeout", type=float, default=60.0)
    parser.add_argument("--poll-interval", type=float, default=0.25)
    parser.add_argument("--skip-sqs", action="store_true")
    args = parser.parse_args()

    dotenv = _read_env_file()
    database_url = _resolve_setting(args.database_url, "DATABASE_URL", dotenv)
    if not database_url:
        raise SystemExit("DATABASE_URL is required (pass --database-url or set in .env)")

    expected = json.loads(args.expected.read_text(encoding="utf-8"))

    sqs = None
    queue_url = None
    dlq_url = None
    if not args.skip_sqs:
        endpoint = _resolve_setting(args.aws_endpoint_url, "AWS_ENDPOINT_URL", dotenv)
        region = _resolve_setting(None, "AWS_DEFAULT_REGION", dotenv) or "us-east-1"
        key = _resolve_setting(None, "AWS_ACCESS_KEY_ID", dotenv)
        secret = _resolve_setting(None, "AWS_SECRET_ACCESS_KEY", dotenv)
        q_name = _resolve_setting(args.queue_name, "QUEUE_NAME", dotenv) or "payment-events"
        d_name = _resolve_setting(args.dlq_name, "DLQ_NAME", dotenv) or "payment-events-dlq"
        sqs = _make_sqs(endpoint, region, key, secret)
        queue_url = sqs.get_queue_url(QueueName=q_name)["QueueUrl"]
        dlq_url = sqs.get_queue_url(QueueName=d_name)["QueueUrl"]

    with psycopg.connect(database_url, autocommit=True) as conn:
        report = reconcile(
            conn,
            expected,
            sqs=sqs,
            queue_url=queue_url,
            dlq_url=dlq_url,
            timeout_seconds=args.timeout,
            poll_interval_seconds=args.poll_interval,
        )

    print(json.dumps(asdict(report), indent=2))
    raise SystemExit(0 if report.ok else 1)


if __name__ == "__main__":
    main()
