"""Integration tests for load/generator.py + load/reconcile.py end-to-end."""

import json

import httpx
import psycopg
import pytest

from load.generator import BASE_CREATED_EPOCH, generate_dataset, sign_payload
from load.reconcile import reconcile
from webhook_processor import relay, worker
from webhook_processor.receiver import create_app, get_now, get_pool, get_settings

pytestmark = pytest.mark.integration


async def test_end_to_end_reconcile_passes_and_catches_drift(
    pool,
    migrated_database_url,
    sqs,
    sqs_settings,
    queue_url,
):
    settings = sqs_settings.model_copy(
        update={
            "database_url": migrated_database_url,
            "webhook_secrets": ["test-secret-012345678901234567890123456789"],
        }
    )
    app = create_app()
    app.dependency_overrides[get_settings] = lambda: settings
    app.dependency_overrides[get_pool] = lambda: pool
    app.dependency_overrides[get_now] = lambda: lambda: float(BASE_CREATED_EPOCH)

    stream, expected = generate_dataset(
        seed=99, events=30, unique=12, malformed_pct=10.0, conflict_pct=10.0
    )
    secret = settings.webhook_secrets[0]

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        for idx, item in enumerate(stream):
            raw = item.raw_body.encode()
            sig = sign_payload(raw, secret, BASE_CREATED_EPOCH)
            resp = await client.post(
                "/webhooks/stripe",
                content=raw,
                headers={"Stripe-Signature": sig},
            )
            if item.kind in {"new", "duplicate"}:
                assert resp.status_code == 200, (idx, resp.text)
            elif item.kind == "malformed":
                assert resp.status_code == 400, (idx, resp.text)
            elif item.kind == "conflict":
                assert resp.status_code == 409, (idx, resp.text)

    while await relay.run_once(pool, sqs, queue_url, settings) > 0:
        pass
    while await worker.run_once(pool, sqs, queue_url, settings) > 0:
        pass

    dlq_url = sqs.get_queue_url(QueueName=settings.dlq_name)["QueueUrl"]
    with psycopg.connect(migrated_database_url, autocommit=True) as conn:
        report = reconcile(
            conn,
            expected,
            sqs=sqs,
            queue_url=queue_url,
            dlq_url=dlq_url,
            timeout_seconds=10.0,
        )
        assert report.ok, report.failures
        assert report.ledger_count == expected["unique_events"]
        assert report.ledger_total_minor == expected["expected_total_minor"]
        assert report.quarantine_count == expected["expected_quarantine_count"]

        # Mutate expected to prove the oracle catches drift.
        bad_expected = dict(expected)
        bad_expected["expected_total_minor"] = expected["expected_total_minor"] + 1
        bad_report = reconcile(
            conn,
            bad_expected,
            sqs=sqs,
            queue_url=queue_url,
            dlq_url=dlq_url,
            timeout_seconds=5.0,
        )
        assert not bad_report.ok
        assert any("ledger_total_minor" in f for f in bad_report.failures)


async def test_second_event_ids_and_partial_refunds_through_the_whole_pipeline(
    pool, migrated_database_url, sqs, sqs_settings, queue_url
):
    secret = "test-secret-012345678901234567890123456789"
    settings = sqs_settings.model_copy(
        update={"database_url": migrated_database_url, "webhook_secrets": [secret]}
    )
    app = create_app()
    app.dependency_overrides[get_settings] = lambda: settings
    app.dependency_overrides[get_pool] = lambda: pool
    app.dependency_overrides[get_now] = lambda: lambda: float(BASE_CREATED_EPOCH)

    def event(event_id, event_type, object_id, amount_field, amount):
        obj = {"id": object_id, amount_field: amount, "currency": "usd", "customer": "cus_1"}
        payload = {"id": event_id, "type": event_type, "created": 1, "data": {"object": obj}}
        return json.dumps(payload).encode()

    deliveries = [
        event("evt_a", "payment_intent.succeeded", "pi_1", "amount", 5000),
        event("evt_b", "payment_intent.succeeded", "pi_1", "amount", 5000),
        event("evt_c", "charge.refunded", "ch_1", "amount_refunded", 300),
        event("evt_d", "charge.refunded", "ch_1", "amount_refunded", 500),
    ]
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        for raw in deliveries:
            resp = await client.post(
                "/webhooks/stripe",
                content=raw,
                headers={"Stripe-Signature": sign_payload(raw, secret, BASE_CREATED_EPOCH)},
            )
            assert resp.status_code == 200, resp.text

    while await relay.run_once(pool, sqs, queue_url, settings) > 0:
        pass
    while await worker.run_once(pool, sqs, queue_url, settings) > 0:
        pass

    with psycopg.connect(migrated_database_url, autocommit=True) as conn:
        total, rows = conn.execute(
            "SELECT sum(amount_minor), count(*) FROM ledger_entries"
        ).fetchone()
        waiting = conn.execute(
            "SELECT count(*) FROM webhook_inbox WHERE status <> 'processed'"
        ).fetchone()[0]
    assert (int(total), waiting) == (5000 - 500, 0)
    assert rows in (2, 3)  # two refund rows, or one if the higher total was consumed first
