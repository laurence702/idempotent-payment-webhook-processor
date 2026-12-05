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


def paid(event_id: str, amount: int = 1250, customer: str = "cus_1") -> dict:
    obj = {"id": "pi_1", "amount": amount, "currency": "usd", "customer": customer}
    return {**PAID, "id": event_id, "data": {"object": obj}}


def refunded(event_id: str, running_total: int) -> dict:
    obj = {"id": "ch_1", "amount_refunded": running_total, "currency": "eur", "customer": "c2"}
    return {**REFUND, "id": event_id, "data": {"object": obj}}


async def apply(pool, payload: dict) -> worker.HandleResult:
    inbox_id = await store(pool, payload)
    return await handle(pool, msg(inbox_id, event_id=payload["id"]))


async def amounts(pool) -> list[int]:
    return [row[3] for row in await ledger(pool)]


async def inbox_statuses(pool) -> list[str]:
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT status FROM webhook_inbox ORDER BY id")
        return [row[0] for row in await cur.fetchall()]


async def test_two_event_ids_for_one_payment_credit_it_once(pool):
    assert await apply(pool, paid("evt_a")) is worker.HandleResult.PROCESSED
    assert await apply(pool, paid("evt_b")) is worker.HandleResult.DUPLICATE
    assert await amounts(pool) == [1250]
    assert await inbox_statuses(pool) == ["processed", "processed"]


@pytest.mark.parametrize("second", [paid("evt_b", amount=9999), paid("evt_b", customer="cus_2")])
async def test_a_second_event_that_disagrees_about_the_payment_is_quarantined(pool, second):
    await apply(pool, paid("evt_a"))
    assert await apply(pool, second) is worker.HandleResult.CONFLICT
    assert await amounts(pool) == [1250]
    assert await inbox_statuses(pool) == ["processed", "quarantined"]
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT reason, event_id FROM quarantine")
        assert await cur.fetchall() == [("object_conflict", "evt_b")]


async def test_partial_refunds_book_only_the_new_part_of_the_running_total(pool):
    assert await apply(pool, refunded("evt_r1", 300)) is worker.HandleResult.PROCESSED
    assert await apply(pool, refunded("evt_r2", 500)) is worker.HandleResult.PROCESSED
    assert await amounts(pool) == [-300, -200]


async def test_refund_totals_arriving_out_of_order_end_at_the_highest_total(pool):
    assert await apply(pool, refunded("evt_r2", 500)) is worker.HandleResult.PROCESSED
    assert await apply(pool, refunded("evt_r1", 300)) is worker.HandleResult.DUPLICATE
    assert await apply(pool, refunded("evt_r3", 500)) is worker.HandleResult.DUPLICATE
    assert await amounts(pool) == [-500]


@pytest.mark.parametrize("totals", [[300] * 20, list(range(100, 2100, 100))])
async def test_concurrent_events_about_one_charge_never_over_refund(pool, totals):
    ids = [await store(pool, refunded(f"evt_c{i}", total)) for i, total in enumerate(totals)]
    await asyncio.gather(
        *(handle(pool, msg(inbox_id, event_id=f"evt_c{i}")) for i, inbox_id in enumerate(ids))
    )
    assert sum(await amounts(pool)) == -max(totals)


async def test_concurrent_events_for_one_payment_credit_it_once(pool, count):
    ids = [await store(pool, paid(f"evt_p{i}")) for i in range(20)]
    results = await asyncio.gather(
        *(handle(pool, msg(inbox_id, event_id=f"evt_p{i}")) for i, inbox_id in enumerate(ids))
    )
    assert results.count(worker.HandleResult.PROCESSED) == 1
    assert await count(pool, "ledger_entries") == 1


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


async def test_counters_split_processed_duplicate_poison_and_retried(
    pool, sqs, queue_url, sqs_settings, monkeypatch, metric_snapshot
):
    inbox_id = await store(pool, PAID)
    snap = metric_snapshot()
    sqs.send_message(QueueUrl=queue_url, MessageBody=msg(inbox_id))
    sqs.send_message(QueueUrl=queue_url, MessageBody="not json")
    deleted = 0
    for _ in range(5):
        deleted += await worker.run_once(pool, sqs, queue_url, sqs_settings)
        if deleted == 2:
            break
    assert snap.changed() == {
        "webhook_worker_messages_total{result=processed}": 1,
        "webhook_worker_messages_total{result=poison}": 1,
    }

    snap = metric_snapshot()
    sqs.send_message(QueueUrl=queue_url, MessageBody=msg(inbox_id))  # a redelivery
    assert await worker.run_once(pool, sqs, queue_url, sqs_settings) == 1
    assert snap.changed() == {"webhook_worker_messages_total{result=duplicate}": 1}

    async def down(pool_, message):
        raise RuntimeError("down")

    snap = metric_snapshot()
    monkeypatch.setattr(worker, "process_one", down)
    sqs.send_message(QueueUrl=queue_url, MessageBody=msg(inbox_id))
    assert await worker.run_once(pool, sqs, queue_url, sqs_settings) == 0
    assert snap.changed() == {"webhook_worker_messages_total{result=retried}": 1}


async def test_refused_delete_is_counted(pool, sqs, queue_url, sqs_settings, metric_snapshot):
    inbox_id = await store(pool, PAID)
    sqs.send_message(QueueUrl=queue_url, MessageBody=msg(inbox_id))
    message = sqs.receive_message(QueueUrl=queue_url, WaitTimeSeconds=2)["Messages"][0]
    snap = metric_snapshot()
    stale = {**message, "ReceiptHandle": "not-a-real-handle"}
    assert worker.delete_batch(sqs, queue_url, [stale]) == [message["MessageId"]]
    assert snap.changed() == {"webhook_worker_delete_refused_total": 1}


async def test_dlq_depth_gauge_reads_the_dlq_and_run_worker_refreshes_it(
    pool, sqs, queue_url, sqs_settings
):
    from prometheus_client import REGISTRY

    dlq_url = sqs.get_queue_url(QueueName=sqs_settings.dlq_name)["QueueUrl"]
    assert worker.refresh_dlq_depth(sqs, dlq_url) == 0
    sqs.send_message(QueueUrl=dlq_url, MessageBody="x")
    sqs.send_message(QueueUrl=dlq_url, MessageBody="y")
    before = REGISTRY.get_sample_value("webhook_dlq_depth_checked_timestamp_seconds")

    stop = asyncio.Event()
    task = asyncio.create_task(worker.run_worker(pool, sqs, queue_url, sqs_settings, stop, dlq_url))
    await asyncio.sleep(0.5)
    stop.set()
    await asyncio.wait_for(task, 5)
    assert REGISTRY.get_sample_value("webhook_dlq_depth") == 2
    assert REGISTRY.get_sample_value("webhook_dlq_depth_checked_timestamp_seconds") >= before
