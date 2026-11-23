"""Worker specs against real Postgres and LocalStack (`make up`)."""

import asyncio
import json

import pytest

from webhook_processor import worker
from webhook_processor.db import transaction
from webhook_processor.store import ClaimResult, claim_event, hash_payload

pytestmark = pytest.mark.integration

PAID = {
    "id": "evt_1",
    "type": "payment_intent.succeeded",
    "created": 1_700_000_000,
    "data": {"object": {"id": "pi_1", "amount": 1250, "currency": "usd", "customer": "cus_1"}},
}
REFUND = {
    "id": "evt_2",
    "type": "charge.refunded",
    "created": 1_700_000_100,
    "data": {"object": {"id": "ch_1", "amount_refunded": 300, "currency": "eur", "customer": "c2"}},
}


async def store(pool, payload: dict | str) -> int:
    body = payload if isinstance(payload, str) else json.dumps(payload)
    event_id = payload["id"] if isinstance(payload, dict) else "evt_raw"
    async with transaction(pool) as conn:
        result = await claim_event(conn, "stripe", event_id, hash_payload(body.encode()), body)
        assert result is ClaimResult.NEW
        cur = await conn.execute("SELECT id FROM webhook_inbox WHERE event_id = %s", (event_id,))
        return (await cur.fetchone())[0]


def msg(inbox_id, provider="stripe", event_id="evt_1") -> str:
    return json.dumps({"inbox_id": inbox_id, "provider": provider, "event_id": event_id})


async def handle(pool, body: str) -> worker.HandleResult:
    async with transaction(pool) as conn:
        return await worker.handle_message(conn, body)


async def ledger(pool):
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT provider, event_id, account_id, amount_minor, currency FROM ledger_entries "
            "ORDER BY id"
        )
        return await cur.fetchall()


async def test_payment_becomes_a_positive_ledger_row_with_uppercase_currency(pool):
    inbox_id = await store(pool, PAID)
    assert await handle(pool, msg(inbox_id)) is worker.HandleResult.PROCESSED
    assert await ledger(pool) == [("stripe", "evt_1", "cus_1", 1250, "USD")]


async def test_refund_becomes_a_negative_ledger_row(pool):
    inbox_id = await store(pool, REFUND)
    await handle(pool, msg(inbox_id, event_id="evt_2"))
    assert await ledger(pool) == [("stripe", "evt_2", "c2", -300, "EUR")]


async def test_worker_trusts_the_inbox_row_not_the_message(pool):
    inbox_id = await store(pool, PAID)
    await handle(pool, msg(inbox_id, provider="evil", event_id="evt_other"))
    assert await ledger(pool) == [("stripe", "evt_1", "cus_1", 1250, "USD")]


async def test_failure_before_commit_leaves_ledger_and_inbox_untouched(pool, count):
    inbox_id = await store(pool, PAID)
    with pytest.raises(RuntimeError):
        async with transaction(pool) as conn:
            await worker.handle_message(conn, msg(inbox_id))
            raise RuntimeError("crash before commit")
    assert await count(pool, "ledger_entries") == 0
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT status FROM webhook_inbox")
        assert await cur.fetchall() == [("received",)]
    assert await handle(pool, msg(inbox_id)) is worker.HandleResult.PROCESSED


async def test_50_concurrent_deliveries_of_one_message_write_one_ledger_row(pool, count):
    inbox_id = await store(pool, PAID)
    results = await asyncio.gather(*(handle(pool, msg(inbox_id)) for _ in range(50)))
    assert results.count(worker.HandleResult.PROCESSED) == 1
    assert results.count(worker.HandleResult.DUPLICATE) == 49
    assert await count(pool, "ledger_entries") == 1


async def test_a_redelivery_waits_for_the_open_transaction_then_reports_duplicate(pool, count):
    inbox_id = await store(pool, PAID)
    started, release = asyncio.Event(), asyncio.Event()

    async def first():
        async with transaction(pool) as conn:
            result = await worker.handle_message(conn, msg(inbox_id))
            started.set()
            await release.wait()
        return result

    holder = asyncio.create_task(first())
    await started.wait()
    second = asyncio.create_task(handle(pool, msg(inbox_id)))
    await asyncio.sleep(0.3)
    assert not second.done(), "the inbox row lock should hold the second delivery back"
    release.set()
    assert await holder is worker.HandleResult.PROCESSED
    assert await asyncio.wait_for(second, 5) is worker.HandleResult.DUPLICATE
    assert await count(pool, "ledger_entries") == 1


async def test_unparseable_message_and_missing_inbox_row_are_poison(pool, count):
    for body in ("{", "[]", json.dumps({"inbox_id": "1"}), json.dumps({"inbox_id": True}), msg(42)):
        assert await handle(pool, body) is worker.HandleResult.POISON
    assert await count(pool, "quarantine") == 5
    assert await count(pool, "ledger_entries") == 0


async def test_stored_body_that_no_longer_parses_is_quarantined_once(pool, count):
    inbox_id = await store(pool, '{"id": "evt_raw", "type": "charge.refunded"}')
    assert await handle(pool, msg(inbox_id, event_id="evt_raw")) is worker.HandleResult.POISON
    assert await handle(pool, msg(inbox_id, event_id="evt_raw")) is worker.HandleResult.POISON
    assert await count(pool, "quarantine") == 1  # the second delivery writes nothing
    assert await count(pool, "ledger_entries") == 0
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT status FROM webhook_inbox")
        assert await cur.fetchall() == [("quarantined",)]
        cur = await conn.execute("SELECT reason, event_id FROM quarantine")
        assert await cur.fetchall() == [("poison", "evt_raw")]


async def test_body_whose_id_differs_from_the_inbox_row_is_poison(pool, count):
    body = json.dumps(PAID)
    async with transaction(pool) as conn:
        await claim_event(conn, "stripe", "evt_other", hash_payload(body.encode()), body)
    assert await handle(pool, msg(1, event_id="evt_other")) is worker.HandleResult.POISON
    assert await count(pool, "ledger_entries") == 0


async def test_run_once_deletes_a_message_only_after_its_transaction_committed(
    pool, count, sqs, queue_url, sqs_settings, monkeypatch
):
    inbox_id = await store(pool, PAID)
    sqs.send_message(QueueUrl=queue_url, MessageBody=msg(inbox_id))
    real = worker.process_one
    calls = {"n": 0}

    async def flaky(pool_, message):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("database went away")
        return await real(pool_, message)

    monkeypatch.setattr(worker, "process_one", flaky)
    assert await worker.run_once(pool, sqs, queue_url, sqs_settings) == 0
    assert await count(pool, "ledger_entries") == 0  # failed: nothing committed, not deleted
    assert await worker.run_once(pool, sqs, queue_url, sqs_settings) == 1  # redelivered
    assert await count(pool, "ledger_entries") == 1
    attrs = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["All"])["Attributes"]
    assert (
        attrs["ApproximateNumberOfMessages"],
        attrs["ApproximateNumberOfMessagesNotVisible"],
    ) == (
        "0",
        "0",
    )


async def test_a_message_that_always_fails_ends_in_the_dlq(
    pool, count, sqs, sqs_settings, queue_url, monkeypatch
):
    inbox_id = await store(pool, PAID)
    sqs.send_message(QueueUrl=queue_url, MessageBody=msg(inbox_id))

    async def always(pool_, message):
        raise RuntimeError("down")

    monkeypatch.setattr(worker, "process_one", always)
    for _ in range(sqs_settings.max_receive_count + 2):
        await worker.run_once(pool, sqs, queue_url, sqs_settings)
    dlq_url = sqs.get_queue_url(QueueName=sqs_settings.dlq_name)["QueueUrl"]
    resp = sqs.receive_message(QueueUrl=dlq_url, WaitTimeSeconds=2, VisibilityTimeout=1)
    assert [json.loads(m["Body"])["inbox_id"] for m in resp.get("Messages", [])] == [inbox_id]
    assert await count(pool, "ledger_entries") == 0


async def test_worker_stops_between_batches_when_asked(pool, sqs, queue_url, sqs_settings):
    stop = asyncio.Event()
    task = asyncio.create_task(worker.run_worker(pool, sqs, queue_url, sqs_settings, stop))
    await asyncio.sleep(0.3)
    stop.set()
    await asyncio.wait_for(task, 5)
