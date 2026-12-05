"""Outbox relay. Moves outbox rows from Postgres to SQS, at-least-once.

Message shape is ADR 0001 decision 6: thin, ``{"inbox_id", "provider", "event_id"}``. The worker
re-reads ``webhook_inbox.raw_body`` inside its own transaction. The relay also re-queues events
that were sent but never applied (``requeue_stale``).
"""

import asyncio
import contextlib
import json
import logging
import random
import signal
import time
from dataclasses import dataclass
from typing import Any

from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from webhook_processor import metrics
from webhook_processor.config import Settings, load_settings
from webhook_processor.db import create_pool, transaction
from webhook_processor.logs import configure_logging
from webhook_processor.queues import ensure_queues, make_sqs_client

log = logging.getLogger(__name__)

SQS_BATCH_LIMIT = 10  # send_message_batch rejects more than 10 entries


@dataclass(frozen=True)
class OutboxRow:
    outbox_id: int
    inbox_id: int
    provider: str
    event_id: str


def encode_message(row: OutboxRow) -> str:
    return json.dumps(
        {"inbox_id": row.inbox_id, "provider": row.provider, "event_id": row.event_id},
        separators=(",", ":"),
    )


async def claim_batch(conn: AsyncConnection, n: int) -> list[OutboxRow]:
    """Lock up to ``n`` unpublished rows for this transaction. Rows locked by another relay are
    skipped, so relays never block each other or claim the same row; the cost is that ids are
    no longer claimed strictly in order. Nothing needs the order: each ledger effect is
    independent and keyed by (provider, event_id)."""
    cur = await conn.execute(
        "SELECT o.id, o.inbox_id, i.provider, i.event_id "
        "FROM outbox o JOIN webhook_inbox i ON i.id = o.inbox_id "
        "WHERE o.published_at IS NULL "
        "ORDER BY o.id LIMIT %s "
        "FOR UPDATE OF o SKIP LOCKED",
        (n,),
    )
    return [OutboxRow(*r) for r in await cur.fetchall()]


def publish_batch(sqs: Any, queue_url: str, rows: list[OutboxRow]) -> list[int]:
    """Send ``rows`` in one send_message_batch call; return the outbox ids SQS accepted.

    The call returns HTTP 200 even when some entries fail, so only ids listed under
    "Successful" count. A call-level error (network, throttling) propagates and nothing is
    marked published.
    """
    if len(rows) > SQS_BATCH_LIMIT:
        raise ValueError(f"at most {SQS_BATCH_LIMIT} rows per batch, got {len(rows)}")
    if not rows:
        return []
    resp = sqs.send_message_batch(
        QueueUrl=queue_url,
        Entries=[{"Id": str(r.outbox_id), "MessageBody": encode_message(r)} for r in rows],
    )
    for failed in resp.get("Failed", []):
        metrics.relay_rejected.inc()
        log.warning(
            "sqs rejected outbox row",
            extra={"outbox_id": int(failed["Id"]), "code": failed.get("Code")},
        )
    return [int(entry["Id"]) for entry in resp.get("Successful", [])]


async def mark_published(conn: AsyncConnection, outbox_ids: list[int]) -> None:
    await conn.execute(
        "UPDATE outbox SET published_at = now(), publish_count = publish_count + 1 "
        "WHERE id = ANY(%s)",
        (outbox_ids,),
    )


REQUEUE_BATCH_LIMIT = 100


async def requeue_stale(conn: AsyncConnection, settings: Settings) -> int:
    """Mark unpublished again the events sent long ago and still not applied: their message
    reached the DLQ or expired. Sending one twice is safe, the ledger books it once."""
    cur = await conn.execute(
        "UPDATE outbox SET published_at = NULL WHERE id IN ("
        " SELECT o.id FROM webhook_inbox i JOIN outbox o ON o.inbox_id = i.id"
        " WHERE i.status = 'received' AND o.publish_count < %s"
        " AND o.published_at < now() - make_interval(secs => %s)"
        " ORDER BY i.id LIMIT %s FOR UPDATE OF o SKIP LOCKED)",
        (
            settings.relay_max_publishes,
            settings.relay_requeue_after_seconds,
            REQUEUE_BATCH_LIMIT,
        ),
    )
    return cur.rowcount


async def count_stuck(conn: AsyncConnection, settings: Settings) -> int:
    """Events out of automatic retries and still not applied: these need a person."""
    cur = await conn.execute(
        "SELECT count(*) FROM webhook_inbox i JOIN outbox o ON o.inbox_id = i.id "
        "WHERE i.status = 'received' AND o.publish_count >= %s "
        "AND o.published_at < now() - make_interval(secs => %s)",
        (settings.relay_max_publishes, settings.relay_requeue_after_seconds),
    )
    return (await cur.fetchone())[0]


async def sweep_stuck(pool: AsyncConnectionPool, settings: Settings) -> int:
    """One sweep: re-queue stale events, refresh the stuck gauge; return how many were re-queued."""
    async with transaction(pool) as conn:
        requeued = await requeue_stale(conn, settings)
        stuck = await count_stuck(conn, settings)
    metrics.relay_requeued.inc(requeued)
    metrics.inbox_stuck.set(stuck)
    if requeued or stuck:
        log.warning(
            "unapplied events found",
            extra={"requeued": requeued, "stuck": stuck},
        )
    return requeued


async def run_once(pool: AsyncConnectionPool, sqs: Any, queue_url: str, settings: Settings) -> int:
    """Claim, publish and mark one batch in one transaction; return how many rows were marked.

    The row locks are held across the SQS call. If the process dies after SQS accepted the
    messages and before COMMIT, the rows are unpublished again and are sent a second time: the
    worker's ledger UNIQUE (provider, event_id) absorbs it. Publish and commit cannot be one
    atomic step across two systems; exactly-once would need a transactional outbox consumer or
    a deduplicating FIFO queue, and the ledger constraint is needed either way.
    """
    async with transaction(pool) as conn:
        rows = await claim_batch(conn, settings.relay_batch_size)
        if not rows:
            return 0
        published = await asyncio.to_thread(publish_batch, sqs, queue_url, rows)
        if published:
            await mark_published(conn, published)
    # Counted after COMMIT: a rolled-back pass republishes the same rows and must not count twice.
    metrics.relay_published.inc(len(published))
    return len(published)


def jittered(interval: float) -> float:
    return interval * random.uniform(0.5, 1.5)


async def run_forever(
    pool: AsyncConnectionPool,
    sqs: Any,
    queue_url: str,
    settings: Settings,
    stop: asyncio.Event,
) -> None:
    """Loop until ``stop`` is set. A batch in progress always finishes; ``stop`` is read between
    batches only. Sleeps (jittered, so replicas do not poll in step) when a pass publishes
    nothing or fails; a pass that publishes rows loops again at once. Stale events are swept
    at most every ``relay_requeue_check_seconds``."""
    next_sweep = 0.0
    while not stop.is_set():
        if time.monotonic() >= next_sweep:
            next_sweep = time.monotonic() + settings.relay_requeue_check_seconds
            try:
                await sweep_stuck(pool, settings)
            except Exception:
                log.warning("stale event sweep failed", exc_info=True)
        try:
            published = await run_once(pool, sqs, queue_url, settings)
        except Exception:
            metrics.relay_pass_failures.inc()
            log.exception("relay pass failed; rolled back, will retry")
            published = 0
        if published == 0:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(
                    stop.wait(), timeout=jittered(settings.relay_poll_interval_seconds)
                )


async def main() -> None:
    settings = load_settings()
    configure_logging(settings.log_level)
    metrics.serve(settings.metrics_host, settings.relay_metrics_port)
    sqs = make_sqs_client(settings)
    queue_url = await asyncio.to_thread(ensure_queues, sqs, settings)
    pool = await create_pool(settings)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    try:
        await run_forever(pool, sqs, queue_url, settings, stop)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
