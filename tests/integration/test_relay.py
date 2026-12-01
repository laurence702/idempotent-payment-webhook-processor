"""Relay specs against real Postgres and LocalStack (`make up`)."""

import asyncio
import json
import time
from collections import Counter

import pytest

from webhook_processor import relay
from webhook_processor.db import transaction
from webhook_processor.store import ClaimResult, claim_event, hash_payload

pytestmark = pytest.mark.integration


async def seed(pool, n: int, start: int = 0) -> None:
    for i in range(start, start + n):
        body = f'{{"id": "evt_{i}"}}'
        async with transaction(pool) as conn:
            result = await claim_event(
                conn, "stripe", f"evt_{i}", hash_payload(body.encode()), body
            )
        assert result is ClaimResult.NEW


def drain(sqs, queue_url: str, expected: int, timeout: float = 10.0) -> list[dict]:
    """Receive until ``expected`` messages are seen or the timeout passes (the caller asserts)."""
    seen: dict[str, dict] = {}
    deadline = time.monotonic() + timeout
    while len(seen) < expected and time.monotonic() < deadline:
        resp = sqs.receive_message(
            QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=1, VisibilityTimeout=60
        )
        for m in resp.get("Messages", []):
            seen[m["MessageId"]] = json.loads(m["Body"])
    return list(seen.values())


async def unpublished(pool) -> int:
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT count(*) FROM outbox WHERE published_at IS NULL")
        return (await cur.fetchone())[0]


class SubsetSqs:
    """Real SQS client that only sends the first ``accept`` entries and reports the rest Failed,
    as send_message_batch does on partial failure (HTTP 200 with a "Failed" list)."""

    def __init__(self, real, accept: int):
        self.real, self.accept = real, accept

    def send_message_batch(self, QueueUrl, Entries):
        resp = self.real.send_message_batch(QueueUrl=QueueUrl, Entries=Entries[: self.accept])
        resp["Failed"] = [
            {"Id": e["Id"], "SenderFault": False, "Code": "InternalError"}
            for e in Entries[self.accept :]
        ]
        return resp


async def test_run_once_publishes_a_thin_message_and_marks_the_row(
    pool, sqs, queue_url, sqs_settings
):
    await seed(pool, 3)
    assert await relay.run_once(pool, sqs, queue_url, sqs_settings) == 3
    bodies = drain(sqs, queue_url, 3)
    assert sorted(b["event_id"] for b in bodies) == ["evt_0", "evt_1", "evt_2"]
    assert set(bodies[0]) == {"inbox_id", "provider", "event_id"}
    assert await unpublished(pool) == 0


async def test_run_once_on_an_empty_outbox_returns_zero(pool, sqs, queue_url, sqs_settings):
    assert await relay.run_once(pool, sqs, queue_url, sqs_settings) == 0


async def test_two_relays_never_send_a_row_twice(pool, sqs, queue_url, sqs_settings):
    settings = sqs_settings.model_copy(update={"relay_batch_size": 5})
    await seed(pool, 60)

    async def relay_loop() -> None:
        while await relay.run_once(pool, sqs, queue_url, settings):
            pass

    await asyncio.gather(relay_loop(), relay_loop(), relay_loop(), relay_loop())
    bodies = drain(sqs, queue_url, 60)
    assert len(bodies) == 60
    assert Counter(b["inbox_id"] for b in bodies).most_common(1)[0][1] == 1
    assert await unpublished(pool) == 0


async def test_partial_sqs_failure_marks_only_the_successful_rows(
    pool, sqs, queue_url, sqs_settings
):
    await seed(pool, 4)
    assert await relay.run_once(pool, SubsetSqs(sqs, accept=3), queue_url, sqs_settings) == 3
    assert await unpublished(pool) == 1
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT id FROM outbox WHERE published_at IS NULL")
        assert await cur.fetchall() == [(4,)]  # the 4th entry was the one reported Failed
    assert await relay.run_once(pool, sqs, queue_url, sqs_settings) == 1
    assert await unpublished(pool) == 0
    assert len(drain(sqs, queue_url, 4)) == 4


async def test_crash_after_publish_before_commit_republishes_the_row(
    pool, sqs, queue_url, sqs_settings
):
    await seed(pool, 1)

    class Crash(Exception):
        pass

    with pytest.raises(Crash):
        async with transaction(pool) as conn:
            rows = await relay.claim_batch(conn, 10)
            assert relay.publish_batch(sqs, queue_url, rows) == [rows[0].outbox_id]
            raise Crash  # process dies before the UPDATE commits

    assert await unpublished(pool) == 1
    assert await relay.run_once(pool, sqs, queue_url, sqs_settings) == 1
    bodies = drain(sqs, queue_url, 2)
    assert [b["event_id"] for b in bodies] == ["evt_0", "evt_0"]
    assert await unpublished(pool) == 0


async def test_database_failure_after_publish_rolls_back_and_republishes(
    pool, sqs, queue_url, sqs_settings, monkeypatch
):
    await seed(pool, 2)

    async def failing_mark(conn, ids):
        raise ConnectionError("database went away")

    with monkeypatch.context() as m:
        m.setattr(relay, "mark_published", failing_mark)
        with pytest.raises(ConnectionError):
            await relay.run_once(pool, sqs, queue_url, sqs_settings)
    assert await unpublished(pool) == 2

    assert await relay.run_once(pool, sqs, queue_url, sqs_settings) == 2
    assert await unpublished(pool) == 0
    assert len(drain(sqs, queue_url, 4)) == 4  # sent once per attempt, none lost


async def test_sqs_call_failure_rolls_back_and_marks_nothing(pool, queue_url, sqs_settings):
    class Down:
        def send_message_batch(self, **_):
            raise ConnectionError("sqs unreachable")

    await seed(pool, 2)
    with pytest.raises(ConnectionError):
        await relay.run_once(pool, Down(), queue_url, sqs_settings)
    assert await unpublished(pool) == 2


def test_publish_batch_rejects_more_than_ten_entries(queue_url):
    rows = [relay.OutboxRow(i, i, "stripe", f"e{i}") for i in range(11)]
    with pytest.raises(ValueError):
        relay.publish_batch(object(), queue_url, rows)


async def test_run_forever_drains_a_backlog_then_stops_on_signal(
    pool, sqs, queue_url, sqs_settings
):
    settings = sqs_settings.model_copy(update={"relay_poll_interval_seconds": 0.05})
    await seed(pool, 35)
    stop = asyncio.Event()
    task = asyncio.create_task(relay.run_forever(pool, sqs, queue_url, settings, stop))
    for _ in range(100):
        if await unpublished(pool) == 0:
            break
        await asyncio.sleep(0.1)
    stop.set()
    await asyncio.wait_for(task, timeout=5)
    assert await unpublished(pool) == 0
    assert len(drain(sqs, queue_url, 35)) == 35


async def test_stop_during_a_batch_lets_the_batch_finish(pool, sqs, queue_url, sqs_settings):
    await seed(pool, 10)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()

    class StopsMidPublish:
        def send_message_batch(self, **kwargs):
            loop.call_soon_threadsafe(stop.set)
            return sqs.send_message_batch(**kwargs)

    await asyncio.wait_for(
        relay.run_forever(pool, StopsMidPublish(), queue_url, sqs_settings, stop), timeout=10
    )
    assert await unpublished(pool) == 0


async def test_run_forever_survives_a_failing_pass_and_recovers(pool, sqs, queue_url, sqs_settings):
    settings = sqs_settings.model_copy(update={"relay_poll_interval_seconds": 0.05})
    await seed(pool, 3)
    stop = asyncio.Event()
    calls = {"n": 0}

    class FlakyOnce:
        def send_message_batch(self, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                raise ConnectionError("blip")
            return sqs.send_message_batch(**kwargs)

    task = asyncio.create_task(relay.run_forever(pool, FlakyOnce(), queue_url, settings, stop))
    for _ in range(100):
        if await unpublished(pool) == 0:
            break
        await asyncio.sleep(0.1)
    stop.set()
    await asyncio.wait_for(task, timeout=5)
    assert await unpublished(pool) == 0
    assert calls["n"] >= 2


async def test_counters_count_committed_publishes_rejects_and_failed_passes(
    pool, sqs, queue_url, sqs_settings, monkeypatch, metric_snapshot
):
    await seed(pool, 4)
    snap = metric_snapshot()
    assert await relay.run_once(pool, SubsetSqs(sqs, accept=3), queue_url, sqs_settings) == 3
    assert snap.changed() == {"webhook_relay_published_total": 3, "webhook_relay_rejected_total": 1}

    async def failing_mark(conn, ids):
        raise ConnectionError("database went away")

    snap = metric_snapshot()
    with monkeypatch.context() as m:
        m.setattr(relay, "mark_published", failing_mark)
        with pytest.raises(ConnectionError):
            await relay.run_once(pool, sqs, queue_url, sqs_settings)
    # SQS accepted the row but the commit failed: it is republished later, so not counted now.
    assert snap.changed() == {}

    stop = asyncio.Event()
    calls = {"n": 0}
    real = relay.run_once

    async def fail_then_stop(*args):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ConnectionError("down")
        published = await real(*args)
        stop.set()
        return published

    snap = metric_snapshot()
    monkeypatch.setattr(relay, "run_once", fail_then_stop)
    await asyncio.wait_for(relay.run_forever(pool, sqs, queue_url, sqs_settings, stop), 10)
    assert snap.changed() == {
        "webhook_relay_pass_failures_total": 1,
        "webhook_relay_published_total": 1,
    }
