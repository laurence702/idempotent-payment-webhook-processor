"""Delete old applied events and old quarantine rows, in batches.

    python -m webhook_processor.prune --older-than-days 90

Only 'processed' events are removed; 'received' and 'quarantined' ones stay. The ledger is never
pruned, so an event redelivered after pruning is recorded again but booked only once.
"""

import argparse

import psycopg

from webhook_processor.config import load_settings

# Longer than SQS can hold a message (14 days) and than a provider is expected to redeliver.
MIN_RETENTION_DAYS = 30
BATCH_SIZE = 1000

_DELETE_EVENTS = """
WITH doomed AS (
    SELECT id FROM webhook_inbox
    WHERE status = 'processed' AND received_at < now() - make_interval(days => %s)
    ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED
), sent AS (
    DELETE FROM outbox WHERE inbox_id IN (SELECT id FROM doomed)
)
DELETE FROM webhook_inbox WHERE id IN (SELECT id FROM doomed)
"""
_DELETE_QUARANTINE = """
DELETE FROM quarantine WHERE id IN (
    SELECT id FROM quarantine WHERE created_at < now() - make_interval(days => %s)
    ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED
)
"""


def prune(database_url: str, older_than_days: int, batch_size: int = BATCH_SIZE) -> dict[str, int]:
    """Return rows deleted per table. Each batch commits on its own, so locks stay short."""
    if older_than_days < MIN_RETENTION_DAYS:
        raise ValueError(f"retention must be at least {MIN_RETENTION_DAYS} days")
    deleted = {"webhook_inbox": 0, "quarantine": 0}
    with psycopg.connect(database_url, autocommit=True) as conn:
        for table, sql in (("webhook_inbox", _DELETE_EVENTS), ("quarantine", _DELETE_QUARANTINE)):
            while True:
                count = conn.execute(sql, (older_than_days, batch_size)).rowcount
                deleted[table] += count
                if count < batch_size:
                    break
    return deleted


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--older-than-days", type=int, required=True)
    args = parser.parse_args()
    try:
        deleted = prune(load_settings().database_url, args.older_than_days)
    except ValueError as exc:
        raise SystemExit(str(exc)) from None
    print(", ".join(f"{table}: {count} deleted" for table, count in deleted.items()))


if __name__ == "__main__":
    main()
