"""Events that were sent but never applied, and pruning. Needs `make up`."""

import asyncio
import json

import pytest
from prometheus_client import REGISTRY

from webhook_processor import relay, worker
from webhook_processor.db import transaction
from webhook_processor.prune import MIN_RETENTION_DAYS, prune
from webhook_processor.store import ClaimResult, claim_event, hash_payload, quarantine

pytestmark = pytest.mark.integration


async def seed(pool, event_id: str = "evt_1") -> None:
    obj = {"id": f"pi_{event_id}", "amount": 100, "currency": "usd", "customer": "c"}
    body = json.dumps(
        {"id": event_id, "type": "payment_intent.succeeded", "created": 1, "data": {"object": obj}}
    )
    async with transaction(pool) as conn:
        result = await claim_event(conn, "stripe", event_id, hash_payload(body.encode()), body)
    assert result is ClaimResult.NEW


async def run(pool, sql: str):
    async with pool.connection() as conn:
        cur = await conn.execute(sql)
        return await cur.fetchall() if cur.description else None


async def age_publishes(pool) -> None:
    await run(pool, "UPDATE outbox SET published_at = published_at - interval '1 hour'")


async def test_an_event_whose_message_was_lost_is_sent_again_and_applied(
    pool, count, sqs, queue_url, sqs_settings, metric_snapshot
):
    await seed(pool)
    assert await relay.run_once(pool, sqs, queue_url, sqs_settings) == 1
    sqs.purge_queue(QueueUrl=queue_url)  # the message is gone: expired, or moved to the DLQ
    assert await relay.sweep_stuck(pool, sqs_settings) == 0  # sent too recently

    await age_publishes(pool)
    snap = metric_snapshot()
    assert await relay.sweep_stuck(pool, sqs_settings) == 1
    assert snap.changed() == {"webhook_relay_requeued_total": 1}
    assert await relay.run_once(pool, sqs, queue_url, sqs_settings) == 1
    assert await run(pool, "SELECT publish_count FROM outbox") == [(2,)]
    assert await worker.run_once(pool, sqs, queue_url, sqs_settings) == 1
    assert await count(pool, "ledger_entries") == 1


async def test_applied_events_are_never_sent_again(pool, sqs, queue_url, sqs_settings):
    await seed(pool)
    await relay.run_once(pool, sqs, queue_url, sqs_settings)
    await worker.run_once(pool, sqs, queue_url, sqs_settings)
    await age_publishes(pool)
    assert await relay.sweep_stuck(pool, sqs_settings) == 0


async def test_resends_stop_at_the_limit_and_the_event_is_counted_as_stuck(
    pool, sqs, queue_url, sqs_settings
):
    settings = sqs_settings.model_copy(update={"relay_max_publishes": 2})
    await seed(pool)
    for expected_requeued in (1, 0):
        assert await relay.run_once(pool, sqs, queue_url, settings) == 1
        await age_publishes(pool)
        assert await relay.sweep_stuck(pool, settings) == expected_requeued
    assert REGISTRY.get_sample_value("webhook_inbox_stuck") == 1


async def test_run_forever_sweeps_on_its_own(pool, sqs, queue_url, sqs_settings):
    settings = sqs_settings.model_copy(
        update={"relay_poll_interval_seconds": 0.05, "relay_requeue_check_seconds": 0.05}
    )
    await seed(pool)
    await relay.run_once(pool, sqs, queue_url, settings)
    await age_publishes(pool)
    stop = asyncio.Event()
    task = asyncio.create_task(relay.run_forever(pool, sqs, queue_url, settings, stop))
    for _ in range(100):
        if await run(pool, "SELECT publish_count FROM outbox") == [(2,)]:
            break
        await asyncio.sleep(0.1)
    stop.set()
    await asyncio.wait_for(task, 5)
    assert await run(pool, "SELECT publish_count FROM outbox") == [(2,)]


async def test_prune_removes_only_old_applied_events(pool, migrated_database_url, count):
    for event_id in ("old_done", "old_waiting", "new_done"):
        await seed(pool, event_id)
    await run(pool, "UPDATE webhook_inbox SET status='processed' WHERE event_id LIKE '%_done'")
    await run(
        pool,
        "UPDATE webhook_inbox SET received_at = now() - interval '100 days' "
        "WHERE event_id LIKE 'old%'",
    )
    async with transaction(pool) as conn:
        await quarantine(conn, "stripe", None, "malformed", b"x")
        await quarantine(conn, "stripe", None, "malformed", b"y")
    await run(
        pool,
        "UPDATE quarantine SET created_at = now() - interval '100 days' "
        "WHERE id = (SELECT min(id) FROM quarantine)",
    )

    deleted = await asyncio.to_thread(prune, migrated_database_url, 90, 1)
    assert deleted == {"webhook_inbox": 1, "quarantine": 1}
    left = await run(pool, "SELECT event_id FROM webhook_inbox ORDER BY id")
    assert left == [("old_waiting",), ("new_done",)]
    assert await count(pool, "outbox") == 2
    assert await count(pool, "quarantine") == 1


def test_prune_refuses_a_retention_shorter_than_the_floor():
    with pytest.raises(ValueError, match="at least"):
        prune("postgresql://unused", MIN_RETENTION_DAYS - 1)
