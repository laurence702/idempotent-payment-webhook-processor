"""S4: drive the app with httpx.AsyncClient + ASGITransport, dependencies overridden.

Real Postgres (``make up``); the pool and settings are injected, the clock is pinned.
"""

import hashlib
import hmac
import json
import logging

import httpx
import pytest
from psycopg_pool import AsyncConnectionPool

from webhook_processor.config import get_settings
from webhook_processor.logs import JsonFormatter
from webhook_processor.receiver import create_app, get_now, get_pool

pytestmark = pytest.mark.integration

NOW = 1_700_000_000
SECRET = "s" * 40
EVENT = {
    "id": "evt_1",
    "type": "payment_intent.succeeded",
    "created": NOW,
    "data": {"object": {"id": "pi_1", "amount": 1250, "currency": "usd", "customer": "cus_1"}},
}


def raw_of(payload: dict) -> bytes:
    return json.dumps(payload).encode()


def sign(body: bytes, t: int = NOW, secret: str = SECRET) -> str:
    mac = hmac.new(secret.encode(), f"{t}.".encode() + body, hashlib.sha256).hexdigest()
    return f"t={t},v1={mac}"


@pytest.fixture
def settings(base_settings):
    return base_settings.model_copy(
        update={
            "webhook_secrets": [SECRET],
            "signature_tolerance_seconds": 300,
            "max_body_bytes": 2048,
        }
    )


@pytest.fixture
def make_client(settings):
    clients: list[httpx.AsyncClient] = []

    def _make(pool: AsyncConnectionPool) -> httpx.AsyncClient:
        app = create_app()
        app.dependency_overrides[get_settings] = lambda: settings
        app.dependency_overrides[get_pool] = lambda: pool
        app.dependency_overrides[get_now] = lambda: lambda: NOW
        client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://receiver"
        )
        clients.append(client)
        return client

    yield _make


@pytest.fixture
async def client(pool, make_client):
    async with make_client(pool) as c:
        yield c


async def post(client, body: bytes, header: str | None = "auto", **kw):
    headers = (
        {} if header is None else {"Stripe-Signature": sign(body) if header == "auto" else header}
    )
    return await client.post("/webhooks/stripe", content=body, headers=headers, **kw)


async def test_valid_signed_event_returns_200_accepted(client, pool, count):
    resp = await post(client, raw_of(EVENT))
    assert resp.status_code == 200
    assert resp.json() == {"status": "accepted"}
    # Ack means durably recorded: both rows are already committed when the response arrives.
    assert await count(pool, "webhook_inbox") == 1
    assert await count(pool, "outbox") == 1


async def test_replayed_event_returns_200_duplicate(client, pool, count):
    body = raw_of(EVENT)
    assert (await post(client, body)).json() == {"status": "accepted"}
    resp = await post(client, body)
    assert resp.status_code == 200
    assert resp.json() == {"status": "duplicate"}
    assert await count(pool, "webhook_inbox") == 1
    assert await count(pool, "outbox") == 1


async def test_bad_signature_returns_401_with_identical_body_for_every_cause(client, count, pool):
    body = raw_of(EVENT)
    wrong_secret = sign(body, secret="x" * 40)
    stale = sign(body, t=NOW - 10_000)
    responses = [
        await post(client, body, header=None),  # missing
        await post(client, body, header="garbage"),  # malformed
        await post(client, body, header=wrong_secret),  # mismatch
        await post(client, body, header=stale),  # stale
    ]
    assert {r.status_code for r in responses} == {401}
    assert len({r.content for r in responses}) == 1
    assert await count(pool, "webhook_inbox") == 0


async def test_stale_timestamp_returns_401(client):
    body = raw_of(EVENT)
    assert (await post(client, body, header=sign(body, t=NOW - 301))).status_code == 401
    assert (await post(client, body, header=sign(body, t=NOW + 301))).status_code == 401
    assert (await post(client, body, header=sign(body, t=NOW - 300))).status_code == 200


async def test_oversized_body_returns_413_without_buffering_it_all(client, pool, count):
    # Declared size over the cap: refused from the header alone.
    body = b"x" * 4096
    resp = await post(client, body)
    assert resp.status_code == 413

    # No Content-Length (chunked): the stream is counted, and reading stops once the cap is
    # crossed. The generator records how much the server pulled from it.
    pulled = 0

    async def chunks():
        nonlocal pulled
        for _ in range(1000):
            pulled += 1024
            yield b"x" * 1024

    resp = await client.post(
        "/webhooks/stripe", content=chunks(), headers={"Stripe-Signature": "t=1,v1=" + "0" * 64}
    )
    assert resp.status_code == 413
    assert pulled < 1000 * 1024  # did not drain the whole 1 MB
    assert await count(pool, "webhook_inbox") == 0


async def test_same_event_id_different_payload_returns_409_and_quarantines(client, pool, count):
    assert (await post(client, raw_of(EVENT))).status_code == 200
    changed = json.loads(raw_of(EVENT))
    changed["data"]["object"]["amount"] = 9999
    resp = await post(client, raw_of(changed))
    assert resp.status_code == 409
    assert await count(pool, "webhook_inbox") == 1
    assert await count(pool, "outbox") == 1
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT reason, event_id, body_bytes FROM quarantine")
        assert await cur.fetchall() == [("payload_conflict", "evt_1", len(raw_of(changed)))]


async def test_malformed_json_with_valid_signature_returns_400_and_quarantines(client, pool, count):
    body = b'{"id": "evt_9", "type": "payment_intent.succeeded", broken'
    resp = await post(client, body)
    assert resp.status_code == 400
    assert await count(pool, "webhook_inbox") == 0
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT reason, event_id FROM quarantine")
        assert await cur.fetchall() == [("malformed", None)]


async def test_unsupported_event_type_returns_200_ignored_and_stores_nothing(client, pool, count):
    other = {**EVENT, "id": "evt_5", "type": "customer.created"}
    resp = await post(client, raw_of(other))
    assert resp.status_code == 200
    assert resp.json() == {"status": "ignored"}
    assert await count(pool, "webhook_inbox") == 0
    assert await count(pool, "quarantine") == 0


async def test_db_down_returns_503_with_retry_after(settings, make_client):
    dead_settings = settings.model_copy(
        update={
            "database_url": "postgresql://nobody:nothing@127.0.0.1:1/none?connect_timeout=1",
            "db_pool_min": 1,
            "db_acquire_timeout_seconds": 0.5,
        }
    )
    dead = AsyncConnectionPool(
        dead_settings.database_url, min_size=1, max_size=1, timeout=0.5, open=False
    )
    await dead.open(wait=False)
    try:
        async with make_client(dead) as client:
            resp = await post(client, raw_of(EVENT))
            assert resp.status_code == 503
            assert int(resp.headers["Retry-After"]) > 0
            ready = await client.get("/readyz")
            assert ready.status_code == 503
            # Liveness must not depend on the database.
            assert (await client.get("/healthz")).status_code == 200
    finally:
        await dead.close()


async def test_readyz_is_200_when_database_reachable(client):
    assert (await client.get("/readyz")).json() == {"status": "ready"}


async def test_invariant_violation_returns_500_without_detail_and_records_nothing(
    client, pool, count, monkeypatch
):
    from webhook_processor import receiver
    from webhook_processor.store import InvariantViolation

    async def broken(*args, **kwargs):
        raise InvariantViolation("secret internal detail")

    monkeypatch.setattr(receiver, "claim_event", broken)
    resp = await post(client, raw_of(EVENT))
    assert resp.status_code == 500
    assert resp.json() == {"error": "internal error"}
    assert "secret" not in resp.text
    assert await count(pool, "webhook_inbox") == 0


async def _accepted_first(client):
    await post(client, raw_of(EVENT))


async def _invariant(client, monkeypatch):
    from webhook_processor import receiver
    from webhook_processor.store import InvariantViolation

    async def broken(*args, **kwargs):
        raise InvariantViolation("x")

    monkeypatch.setattr(receiver, "claim_event", broken)


CONFLICTING = {**EVENT, "data": {"object": {**EVENT["data"]["object"], "amount": 9999}}}
IGNORED = {**EVENT, "id": "evt_ign", "type": "customer.created"}


@pytest.mark.parametrize(
    ("outcome", "setup", "body", "header"),
    [
        ("accepted", None, raw_of(EVENT), "auto"),
        ("duplicate", _accepted_first, raw_of(EVENT), "auto"),
        ("conflict", _accepted_first, raw_of(CONFLICTING), "auto"),
        ("unauthorized", None, raw_of(EVENT), "t=1,v1=00"),
        ("too_large", None, b"x" * 4096, "auto"),
        ("malformed", None, b"{not json", "auto"),
        ("ignored", None, raw_of(IGNORED), "auto"),
        ("internal_error", _invariant, raw_of(EVENT), "auto"),
    ],
)
async def test_each_answer_moves_exactly_its_own_outcome_counter(
    client, monkeypatch, metric_snapshot, outcome, setup, body, header
):
    if setup is _invariant:
        await setup(client, monkeypatch)
    elif setup is not None:
        await setup(client)
    snap = metric_snapshot()
    await post(client, body, header)
    assert snap.changed() == {f"webhook_receiver_requests_total{{outcome={outcome}}}": 1}


async def test_database_down_counts_unavailable(settings, make_client, metric_snapshot):
    dead = AsyncConnectionPool(
        "postgresql://nobody:nothing@127.0.0.1:1/none?connect_timeout=1",
        min_size=1,
        max_size=1,
        timeout=0.5,
        open=False,
    )
    await dead.open(wait=False)
    try:
        async with make_client(dead) as client:
            snap = metric_snapshot()
            assert (await post(client, raw_of(EVENT))).status_code == 503
            assert (await client.get("/readyz")).status_code == 503
    finally:
        await dead.close()
    # Readiness probes are not deliveries and are not counted.
    assert snap.changed() == {"webhook_receiver_requests_total{outcome=unavailable}": 1}


async def test_metrics_endpoint_serves_prometheus_text(client):
    await post(client, raw_of(EVENT))
    resp = await client.get("/metrics")
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/plain")
    assert 'webhook_receiver_requests_total{outcome="accepted"}' in resp.text


async def test_each_delivery_logs_one_line_with_event_id_and_no_body_or_signature(client, caplog):
    body = raw_of(EVENT)
    header = sign(body)
    with caplog.at_level(logging.INFO, logger="webhook_processor.receiver"):
        await post(client, body, header)
    answers = [r for r in caplog.records if getattr(r, "outcome", None)]
    assert [(r.outcome, r.status, r.event_id) for r in answers] == [("accepted", 200, "evt_1")]
    formatted = "\n".join(JsonFormatter().format(r) for r in caplog.records)
    assert header.split("v1=")[1] not in formatted
    assert "cus_1" not in formatted
