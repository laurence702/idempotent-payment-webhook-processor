"""SQS consumer. Applies each event's ledger effect once, per event id and per object.

The message is thin (ADR 0001, decision 6): the worker reads the inbox row by id and takes
provider and event_id from it, never from the message. A message is deleted only after the
transaction that wrote the ledger row has committed.
"""

import asyncio
import contextlib
import json
import logging
import random
import signal
import time
from enum import StrEnum
from typing import Any

from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from webhook_processor import metrics
from webhook_processor.config import Settings, load_settings
from webhook_processor.db import create_pool, transaction
from webhook_processor.logs import configure_logging
from webhook_processor.queues import ensure_queues, make_sqs_client
from webhook_processor.schemas import (
    LedgerEffect,
    MalformedEvent,
    UnsupportedEventType,
    parse_event,
)
from webhook_processor.store import quarantine

log = logging.getLogger(__name__)

SQS_BATCH_LIMIT = 10  # receive_message and delete_message_batch both cap at 10
_UNKNOWN_PROVIDER = "unknown"
_MAX_PROVIDER_CHARS = 64
_OBJECT_LOCK_SPACE = 1  # first key of the two-int advisory lock, one per (provider, object id)

# The sign predicate is literal so the planner can use the matching partial unique index.
_BOOKED_SQL = {
    True: "SELECT max(object_total_minor), min(account_id), max(account_id), min(currency), "
    "max(currency) FROM ledger_entries WHERE provider = %s AND object_id = %s AND amount_minor > 0",
    False: "SELECT max(object_total_minor), min(account_id), max(account_id), min(currency), "
    "max(currency) FROM ledger_entries WHERE provider = %s AND object_id = %s AND amount_minor < 0",
}


class HandleResult(StrEnum):
    PROCESSED = "processed"  # ledger row written, inbox marked processed
    DUPLICATE = "duplicate"  # effect already booked (redelivery or second event): nothing written
    CONFLICT = "conflict"  # contradicts what is booked for the object; recorded in quarantine
    POISON = "poison"  # can never succeed; recorded in quarantine, safe to delete


def _read_message(body: str) -> tuple[int | None, str]:
    """Return (inbox_id, provider hint). The hint is only used to label a quarantine row when
    the inbox row cannot be found; it never selects what gets written to the ledger."""
    try:
        msg = json.loads(body)
    except ValueError:
        return None, _UNKNOWN_PROVIDER
    if not isinstance(msg, dict):
        return None, _UNKNOWN_PROVIDER
    provider = msg.get("provider")
    hint = provider[:_MAX_PROVIDER_CHARS] if isinstance(provider, str) else _UNKNOWN_PROVIDER
    inbox_id = msg.get("inbox_id")
    if isinstance(inbox_id, bool) or not isinstance(inbox_id, int):
        return None, hint
    return inbox_id, hint


async def handle_message(conn: AsyncConnection, body: str) -> HandleResult:
    """Apply one thin message inside the caller's transaction (``db.transaction``).

    The inbox row is locked FOR UPDATE, so a second worker holding a redelivery of the same
    message waits, then sees ``processed`` and does nothing. The ledger UNIQUE constraint is
    still what makes a double write impossible; the lock only avoids the wasted attempt.
    Exceptions other than the poison cases propagate: the caller rolls back and SQS redelivers.
    """
    inbox_id, provider_hint = _read_message(body)
    if inbox_id is None:
        await quarantine(conn, provider_hint, None, "poison", body.encode())
        return HandleResult.POISON

    cur = await conn.execute(
        "SELECT provider, event_id, raw_body, status FROM webhook_inbox WHERE id = %s FOR UPDATE",
        (inbox_id,),
    )
    row = await cur.fetchone()
    if row is None:
        # Pruned before consumption, or a message that never came from the relay.
        await quarantine(conn, provider_hint, None, "poison", body.encode())
        return HandleResult.POISON
    provider, event_id, raw_body, status = row
    if status == "processed":
        return HandleResult.DUPLICATE
    if status == "quarantined":
        return HandleResult.POISON

    raw = raw_body.encode()
    try:
        event = parse_event(raw)
        if event.id != event_id:
            raise MalformedEvent(("id:mismatch_with_inbox_row",))
    except (MalformedEvent, UnsupportedEventType):
        # The receiver parsed this body before storing it, so a failure here means the row
        # was altered or the schema changed: retrying cannot help.
        await conn.execute(
            "UPDATE webhook_inbox SET status = 'quarantined' WHERE id = %s", (inbox_id,)
        )
        await quarantine(conn, provider, event_id, "poison", raw)
        return HandleResult.POISON

    result = await _book(conn, provider, event.ledger_effect())
    if result is HandleResult.CONFLICT:
        await conn.execute(
            "UPDATE webhook_inbox SET status = 'quarantined' WHERE id = %s", (inbox_id,)
        )
        await quarantine(conn, provider, event_id, "object_conflict", raw)
        return result
    await conn.execute("UPDATE webhook_inbox SET status = 'processed' WHERE id = %s", (inbox_id,))
    return result


async def _book(conn: AsyncConnection, provider: str, effect: LedgerEffect) -> HandleResult:
    """Write the part of ``effect`` not yet in the ledger.

    The advisory lock serialises events about one object, so the read below sees every
    committed entry for it (READ COMMITTED). The partial unique indexes are the backstop.
    """
    await conn.execute(
        "SELECT pg_advisory_xact_lock(%s, hashtext(%s))",
        (_OBJECT_LOCK_SPACE, f"{provider}:{effect.object_id}"),
    )
    is_payment = effect.amount_minor > 0
    cur = await conn.execute(_BOOKED_SQL[is_payment], (provider, effect.object_id))
    booked, account_low, account_high, currency_low, currency_high = await cur.fetchone()
    total = abs(effect.amount_minor)
    amount = effect.amount_minor
    if booked is not None:
        same_owner = account_low == account_high == effect.account_id
        same_currency = currency_low == currency_high == effect.currency
        if not (same_owner and same_currency):
            return HandleResult.CONFLICT
        if is_payment:
            return HandleResult.DUPLICATE if total == booked else HandleResult.CONFLICT
        if total <= booked:
            return HandleResult.DUPLICATE  # an older or repeated running total
        amount = -(total - booked)
    cur = await conn.execute(
        "INSERT INTO ledger_entries "
        "(provider, event_id, account_id, amount_minor, currency, object_id, object_total_minor) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s) "
        "ON CONFLICT (provider, event_id) DO NOTHING",
        (
            provider,
            effect.event_id,
            effect.account_id,
            amount,
            effect.currency,
            effect.object_id,
            total,
        ),
    )
    return HandleResult.PROCESSED if cur.rowcount == 1 else HandleResult.DUPLICATE


def backoff_seconds(receive_count: int, settings: Settings) -> int:
    """Full-jitter exponential backoff for change_message_visibility: uniform in
    [0, min(cap, base * 2**(receive_count - 1))], so retries from many messages spread out."""
    ceiling = min(
        settings.worker_backoff_cap_seconds,
        settings.worker_backoff_base_seconds * 2 ** max(receive_count - 1, 0),
    )
    return int(random.uniform(0, ceiling))


def delete_batch(sqs: Any, queue_url: str, messages: list[dict]) -> list[str]:
    """Delete ``messages``; return the ids SQS refused. Like send_message_batch, the call returns
    HTTP 200 with a "Failed" list. A message that stays undeleted is redelivered and absorbed by
    the ledger constraint, so a failure here costs a repeat, never a wrong ledger."""
    if len(messages) > SQS_BATCH_LIMIT:
        raise ValueError(f"at most {SQS_BATCH_LIMIT} messages per batch, got {len(messages)}")
    if not messages:
        return []
    resp = sqs.delete_message_batch(
        QueueUrl=queue_url,
        Entries=[{"Id": m["MessageId"], "ReceiptHandle": m["ReceiptHandle"]} for m in messages],
    )
    failed = [f["Id"] for f in resp.get("Failed", [])]
    for f in resp.get("Failed", []):
        metrics.worker_delete_refused.inc()
        log.warning("sqs refused delete", extra={"message_id": f["Id"], "code": f.get("Code")})
    return failed


async def process_one(pool: AsyncConnectionPool, message: dict) -> HandleResult:
    async with transaction(pool) as conn:
        return await handle_message(conn, message["Body"])


async def run_once(pool: AsyncConnectionPool, sqs: Any, queue_url: str, settings: Settings) -> int:
    """Receive one batch, handle each message in its own transaction, delete the ones that
    committed, back off the ones that failed. Return how many messages were deleted."""
    resp = await asyncio.to_thread(
        sqs.receive_message,
        QueueUrl=queue_url,
        MaxNumberOfMessages=settings.worker_batch_size,
        WaitTimeSeconds=settings.worker_wait_seconds,
        AttributeNames=["ApproximateReceiveCount"],
    )
    done: list[dict] = []
    for message in resp.get("Messages", []):
        try:
            result = await process_one(pool, message)
        except Exception:
            count = int(message.get("Attributes", {}).get("ApproximateReceiveCount", "1"))
            metrics.worker_messages.labels("retried").inc()
            log.exception(
                "message failed; rolled back, will be redelivered",
                extra={"message_id": message["MessageId"], "count": count},
            )
            with contextlib.suppress(Exception):
                await asyncio.to_thread(
                    sqs.change_message_visibility,
                    QueueUrl=queue_url,
                    ReceiptHandle=message["ReceiptHandle"],
                    VisibilityTimeout=backoff_seconds(count, settings),
                )
            continue
        metrics.worker_messages.labels(result.value).inc()
        if result in (HandleResult.POISON, HandleResult.CONFLICT):
            log.warning(
                "message quarantined",
                extra={"message_id": message["MessageId"], "outcome": result.value},
            )
        done.append(message)
    failed = await asyncio.to_thread(delete_batch, sqs, queue_url, done)
    return len(done) - len(failed)


def refresh_dlq_depth(sqs: Any, dlq_url: str) -> int:
    """Set webhook_dlq_depth from one get_queue_attributes call; return the depth."""
    attrs = sqs.get_queue_attributes(
        QueueUrl=dlq_url, AttributeNames=["ApproximateNumberOfMessages"]
    )["Attributes"]
    depth = int(attrs["ApproximateNumberOfMessages"])
    metrics.dlq_depth.set(depth)
    metrics.dlq_depth_checked.set(time.time())
    return depth


async def run_worker(
    pool: AsyncConnectionPool,
    sqs: Any,
    queue_url: str,
    settings: Settings,
    stop: asyncio.Event,
    dlq_url: str | None = None,
) -> None:
    """Loop until ``stop`` is set. ``stop`` is read between batches, so a batch in progress
    finishes and the longest wait on SIGTERM is one long poll. With ``dlq_url``, the DLQ depth
    gauge is refreshed at most every ``worker_dlq_check_seconds``, between batches."""
    next_dlq_check = 0.0
    while not stop.is_set():
        if dlq_url is not None and time.monotonic() >= next_dlq_check:
            next_dlq_check = time.monotonic() + settings.worker_dlq_check_seconds
            try:
                await asyncio.to_thread(refresh_dlq_depth, sqs, dlq_url)
            except Exception:
                log.warning("dlq depth check failed", exc_info=True)
        try:
            await run_once(pool, sqs, queue_url, settings)
        except Exception:
            log.exception("worker pass failed; will retry")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=1.0)


async def main() -> None:
    settings = load_settings()
    configure_logging(settings.log_level)
    metrics.serve(settings.metrics_host, settings.worker_metrics_port)
    sqs = make_sqs_client(settings)
    queue_url = await asyncio.to_thread(ensure_queues, sqs, settings)
    dlq_url = (await asyncio.to_thread(sqs.get_queue_url, QueueName=settings.dlq_name))["QueueUrl"]
    pool = await create_pool(settings)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    try:
        await run_worker(pool, sqs, queue_url, settings, stop, dlq_url)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
