"""Idempotency specs against real Postgres and LocalStack (`make up`)."""

import asyncio
import json

import pytest

from webhook_processor import relay, worker
from webhook_processor.db import transaction
from webhook_processor.store import ClaimResult, claim_event, hash_payload, quarantine

pytestmark = pytest.mark.integration

BODY = '{"id": "evt_1"}'
HASH = hash_payload(BODY.encode())


async def claim(pool, event_id="evt_1", payload_hash=HASH, body=BODY, provider="stripe"):
    async with transaction(pool) as conn:
        return await claim_event(conn, provider, event_id, payload_hash, body)


async def test_first_claim_is_new_and_writes_inbox_and_outbox_atomically(pool, count):
    assert await claim(pool) is ClaimResult.NEW
    assert await count(pool, "webhook_inbox") == 1
    assert await count(pool, "outbox") == 1
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT o.published_at, i.status, i.event_id "
            "FROM outbox o JOIN webhook_inbox i ON i.id = o.inbox_id"
        )
        assert await cur.fetchall() == [(None, "received", "evt_1")]


async def test_same_event_same_payload_is_duplicate_and_writes_nothing_new(pool, count):
    assert await claim(pool) is ClaimResult.NEW
    assert await claim(pool) is ClaimResult.DUPLICATE
    assert await claim(pool) is ClaimResult.DUPLICATE
    assert await count(pool, "webhook_inbox") == 1
    assert await count(pool, "outbox") == 1


async def test_same_event_different_payload_is_conflict(pool, count):
    assert await claim(pool) is ClaimResult.NEW
    other = '{"id": "evt_1", "amount": 1}'
    assert await claim(pool, payload_hash=hash_payload(other.encode()), body=other) is (
        ClaimResult.CONFLICT
    )
    assert await count(pool, "webhook_inbox") == 1
    assert await count(pool, "outbox") == 1
    async with pool.connection() as conn:  # the first body wins and is left untouched
        cur = await conn.execute("SELECT payload_hash, raw_body FROM webhook_inbox")
        [(stored_hash, stored_body)] = await cur.fetchall()
    assert bytes(stored_hash) == HASH
    assert stored_body == BODY


async def test_same_event_id_from_another_provider_is_a_different_key(pool, count):
    assert await claim(pool, provider="stripe") is ClaimResult.NEW
    assert await claim(pool, provider="other") is ClaimResult.NEW
    assert await count(pool, "webhook_inbox") == 2


async def test_race_100_parallel_same_key_yields_exactly_one_new(pool, count):
    """The project's headline claim: 100 simultaneous deliveries of one event, one effect."""
    results = await asyncio.gather(*(claim(pool) for _ in range(100)))
    assert results.count(ClaimResult.NEW) == 1
    assert results.count(ClaimResult.DUPLICATE) == 99
    assert await count(pool, "webhook_inbox") == 1
    assert await count(pool, "outbox") == 1


async def test_race_100_parallel_with_two_payloads_has_one_winner_and_the_rest_split(pool, count):
    other = '{"id": "evt_1", "amount": 1}'
    other_hash = hash_payload(other.encode())
    jobs = [
        claim(pool) if i % 2 else claim(pool, payload_hash=other_hash, body=other)
        for i in range(100)
    ]
    results = await asyncio.gather(*jobs)
    assert results.count(ClaimResult.NEW) == 1
    assert (
        results.count(ClaimResult.NEW)
        + results.count(ClaimResult.DUPLICATE)
        + results.count(ClaimResult.CONFLICT)
        == 100
    )
    assert await count(pool, "webhook_inbox") == 1
    assert await count(pool, "outbox") == 1


async def _hold_open_then(pool, started: asyncio.Event, release: asyncio.Event, *, fail: bool):
    """Claim, keep the transaction open until told, then commit (or raise to roll back)."""
    async with transaction(pool) as conn:
        result = await claim_event(conn, "stripe", "evt_1", HASH, BODY)
        started.set()
        await release.wait()
        if fail:
            raise RuntimeError("simulated failure before commit")
    return result


async def test_second_claim_waits_for_first_open_transaction_then_sees_a_duplicate(pool, count):
    started, release = asyncio.Event(), asyncio.Event()
    first = asyncio.create_task(_hold_open_then(pool, started, release, fail=False))
    await started.wait()
    second = asyncio.create_task(claim(pool))
    await asyncio.sleep(0.3)
    assert not second.done(), "the second INSERT should be blocked on the open transaction"
    release.set()
    assert await first is ClaimResult.NEW
    assert await asyncio.wait_for(second, 5) is ClaimResult.DUPLICATE
    assert await count(pool, "webhook_inbox") == 1


async def test_rollback_of_first_claim_lets_second_claim_win(pool, count):
    started, release = asyncio.Event(), asyncio.Event()
    first = asyncio.create_task(_hold_open_then(pool, started, release, fail=True))
    await started.wait()
    second = asyncio.create_task(claim(pool))
    await asyncio.sleep(0.3)
    assert not second.done()
    release.set()
    with pytest.raises(RuntimeError):
        await first
    assert await asyncio.wait_for(second, 5) is ClaimResult.NEW
    assert await count(pool, "webhook_inbox") == 1
    assert await count(pool, "outbox") == 1


async def test_failure_after_claim_rolls_back_inbox_and_outbox_together(pool, count):
    with pytest.raises(RuntimeError):
        async with transaction(pool) as conn:
            await claim_event(conn, "stripe", "evt_1", HASH, BODY)
            raise RuntimeError("crash before commit")
    assert await count(pool, "webhook_inbox") == 0
    assert await count(pool, "outbox") == 0
    assert await claim(pool) is ClaimResult.NEW  # and the event is still claimable afterwards


async def test_quarantine_stores_hash_length_and_redacted_excerpt_never_the_full_body(pool):
    body = b'{"card": "4242424242424242", "pad": "' + b"x" * 5000 + b'"}'
    async with transaction(pool) as conn:
        await quarantine(conn, "stripe", "evt_9", "payload_conflict", body)
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT reason, event_id, payload_hash, body_bytes, body_excerpt FROM quarantine"
        )
        [(reason, event_id, stored_hash, length, excerpt)] = await cur.fetchall()
    assert (reason, event_id, length) == ("payload_conflict", "evt_9", len(body))
    assert bytes(stored_hash) == hash_payload(body)
    assert "4242424242424242" not in excerpt
    assert "[digits]" in excerpt
    assert len(excerpt) <= 256


async def test_quarantine_accepts_an_unknown_event_id(pool, count):
    async with transaction(pool) as conn:
        await quarantine(conn, "stripe", None, "malformed", b"not json")
    assert await count(pool, "quarantine") == 1


def _event_body(event_id: str = "evt_1") -> str:
    return json.dumps(
        {
            "id": event_id,
            "type": "payment_intent.succeeded",
            "created": 1_700_000_000,
            "data": {"object": {"id": "pi_1", "amount": 1250, "currency": "usd", "customer": "c1"}},
        }
    )


async def _drain_worker(pool, sqs, queue_url, settings, passes: int = 3) -> None:
    for _ in range(passes):
        await worker.run_once(pool, sqs, queue_url, settings)


async def test_relay_double_publish_still_yields_one_ledger_row(
    pool, count, sqs, queue_url, sqs_settings
):
    """The relay crash window: SQS accepted the message but the commit never happened, so the
    row is published again. Two messages reach the worker; the ledger gets one row."""
    body = _event_body()
    await claim(pool, payload_hash=hash_payload(body.encode()), body=body)
    assert await relay.run_once(pool, sqs, queue_url, sqs_settings) == 1
    async with pool.connection() as conn:
        await conn.execute("UPDATE outbox SET published_at = NULL")
    assert await relay.run_once(pool, sqs, queue_url, sqs_settings) == 1

    await _drain_worker(pool, sqs, queue_url, sqs_settings)
    assert await count(pool, "ledger_entries") == 1
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT status FROM webhook_inbox")
        assert await cur.fetchall() == [("processed",)]


async def test_worker_redelivery_yields_one_ledger_row(pool, count):
    body = _event_body()
    await claim(pool, payload_hash=hash_payload(body.encode()), body=body)
    message = json.dumps({"inbox_id": 1, "provider": "stripe", "event_id": "evt_1"})
    results = []
    for _ in range(3):
        async with transaction(pool) as conn:
            results.append(await worker.handle_message(conn, message))
    assert results == [
        worker.HandleResult.PROCESSED,
        worker.HandleResult.DUPLICATE,
        worker.HandleResult.DUPLICATE,
    ]
    assert await count(pool, "ledger_entries") == 1


async def test_poison_message_is_quarantined_and_does_not_block_the_queue(
    pool, count, sqs, queue_url, sqs_settings
):
    body = _event_body()
    await claim(pool, payload_hash=hash_payload(body.encode()), body=body)
    sqs.send_message(QueueUrl=queue_url, MessageBody="not json at all")
    sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps({"inbox_id": 9999}))
    await relay.run_once(pool, sqs, queue_url, sqs_settings)

    await _drain_worker(pool, sqs, queue_url, sqs_settings)
    assert await count(pool, "quarantine") == 2
    assert await count(pool, "ledger_entries") == 1
    attrs = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["All"])["Attributes"]
    assert attrs["ApproximateNumberOfMessages"] == "0"
    assert attrs["ApproximateNumberOfMessagesNotVisible"] == "0"
