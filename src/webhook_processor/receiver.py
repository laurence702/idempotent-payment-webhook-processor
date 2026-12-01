"""FastAPI app. POST /webhooks/stripe (Stripe-shaped, synthetic), /healthz, /readyz, /metrics.

Ack means "durably recorded", NOT "processed" (invariant 4): a 2xx is sent only after the inbox
and outbox rows have committed. The worker applies the event to the ledger later.

Run with ``uvicorn --factory webhook_processor.receiver:create_app``.
"""

import logging
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import APIRouter, Depends, FastAPI, Request
from fastapi.responses import JSONResponse, Response
from psycopg import OperationalError
from psycopg_pool import AsyncConnectionPool, PoolTimeout

from webhook_processor.config import Settings, get_settings
from webhook_processor.db import create_pool, transaction
from webhook_processor.logs import configure_logging
from webhook_processor.metrics import receiver_requests, render
from webhook_processor.schemas import MalformedEvent, UnsupportedEventType, parse_event
from webhook_processor.signature import SignatureError, verify_signature
from webhook_processor.store import (
    ClaimResult,
    InvariantViolation,
    claim_event,
    hash_payload,
    quarantine,
)

log = logging.getLogger("webhook_processor.receiver")

PROVIDER = "stripe"
RETRY_AFTER_SECONDS = 2
# Same bytes for every signature failure: which check failed is information for an attacker.
_UNAUTHORIZED = {"error": "invalid signature"}


class BodyTooLarge(Exception):
    pass


def get_pool(request: Request) -> AsyncConnectionPool:
    return request.app.state.pool


def get_now() -> Callable[[], float]:
    """The clock, as a dependency so tests can pin it."""
    return time.time


async def read_capped_body(request: Request, limit: int) -> bytes:
    """Read the body, refusing to hold more than ``limit`` bytes.

    Content-Length is only a hint (a client can lie, or send chunked with none), so it is
    checked for a cheap early refusal AND the stream is counted: we stop reading at the first
    chunk that crosses the cap, so memory never exceeds ``limit`` plus one chunk.
    """
    declared = request.headers.get("content-length")
    if declared is not None and declared.isdigit() and int(declared) > limit:
        raise BodyTooLarge
    chunks: list[bytes] = []
    total = 0
    async for chunk in request.stream():
        total += len(chunk)
        if total > limit:
            raise BodyTooLarge
        chunks.append(chunk)
    return b"".join(chunks)


def _unavailable() -> JSONResponse:
    return JSONResponse(
        {"error": "temporarily unavailable"},
        status_code=503,
        headers={"Retry-After": str(RETRY_AFTER_SECONDS)},
    )


def _answer(
    outcome: str,
    response: JSONResponse,
    event_id: str | None = None,
    level: int = logging.INFO,
    code: str | None = None,
) -> JSONResponse:
    """Count, log and return. Every delivery answer goes through here exactly once."""
    receiver_requests.labels(outcome).inc()
    log.log(
        level,
        "webhook %s",
        outcome,
        extra={
            "outcome": outcome,
            "status": response.status_code,
            "provider": PROVIDER,
            "event_id": event_id,
            "code": code,
        },
    )
    return response


SettingsDep = Annotated[Settings, Depends(get_settings)]
PoolDep = Annotated[AsyncConnectionPool, Depends(get_pool)]
NowDep = Annotated[Callable[[], float], Depends(get_now)]

router = APIRouter()


@router.post("/webhooks/stripe")
async def receive(
    request: Request,
    settings: SettingsDep,
    pool: PoolDep,
    now: NowDep,
) -> JSONResponse:
    # No pydantic body parameter on purpose: the HMAC covers the exact bytes received, and
    # parsing then re-serialising would change key order or whitespace and break it.
    try:
        raw = await read_capped_body(request, settings.max_body_bytes)
    except BodyTooLarge:
        return _answer(
            "too_large",
            JSONResponse({"error": "payload too large"}, status_code=413),
            level=logging.WARNING,
        )

    # Verify before parsing: unauthenticated input should touch as little code as possible.
    try:
        verify_signature(
            raw,
            request.headers.get("Stripe-Signature"),
            settings.webhook_secrets,
            now=int(now()),
            tolerance=settings.signature_tolerance_seconds,
        )
    except SignatureError as exc:
        return _answer(
            "unauthorized",
            JSONResponse(_UNAUTHORIZED, status_code=401),
            level=logging.WARNING,
            code=type(exc).__name__,
        )

    try:
        event = parse_event(raw)
    except UnsupportedEventType as exc:
        # A real provider sends many event types; a non-2xx would make it retry them forever.
        return _answer("ignored", JSONResponse({"status": "ignored"}), code=exc.event_type[:64])
    except MalformedEvent as exc:
        try:
            async with transaction(pool) as conn:
                await quarantine(conn, PROVIDER, None, "malformed", raw)
        except (PoolTimeout, OperationalError):
            return _answer("unavailable", _unavailable(), level=logging.ERROR)
        return _answer(
            "malformed",
            JSONResponse({"error": "malformed event"}, status_code=400),
            level=logging.WARNING,
            code=str(exc),
        )

    try:
        async with transaction(pool) as conn:
            result = await claim_event(conn, PROVIDER, event.id, hash_payload(raw), raw.decode())
            if result is ClaimResult.CONFLICT:
                # Same transaction as the claim (which wrote nothing): the refusal is durable
                # before the 409 leaves.
                await quarantine(conn, PROVIDER, event.id, "payload_conflict", raw)
    except (PoolTimeout, OperationalError):
        # Pool exhausted or database down. Never 200 (nothing was recorded) and never a 500
        # with a stack trace: 503 + Retry-After tells the provider to come back.
        return _answer("unavailable", _unavailable(), event.id, logging.ERROR)
    except InvariantViolation:
        # A bug or a misconfigured isolation level, not load: 500 rather than 503 so it is not
        # mistaken for capacity in dashboards (ADR 0001 decision 7). Nothing was recorded, so
        # the retry is safe.
        log.exception("invariant violated while recording an event", extra={"event_id": event.id})
        return _answer(
            "internal_error",
            JSONResponse({"error": "internal error"}, status_code=500),
            event.id,
            logging.ERROR,
        )

    # The transaction has committed by here.
    if result is ClaimResult.NEW:
        return _answer("accepted", JSONResponse({"status": "accepted"}), event.id)
    if result is ClaimResult.DUPLICATE:
        # Must be 2xx: a non-2xx makes the provider retry forever, the storm we defend against.
        return _answer("duplicate", JSONResponse({"status": "duplicate"}), event.id)
    return _answer(
        "conflict",
        JSONResponse({"error": "event id reused with a different payload"}, status_code=409),
        event.id,
        logging.WARNING,
    )


@router.get("/healthz")
async def healthz() -> dict[str, str]:
    """Liveness: the process is up. Never touches the database, so a database outage does not
    make an orchestrator kill a healthy process."""
    return {"status": "ok"}


@router.get("/readyz")
async def readyz(pool: PoolDep) -> JSONResponse:
    """Readiness: can this process serve traffic, i.e. reach the database? A failing readiness
    check takes the instance out of rotation without restarting it."""
    try:
        async with pool.connection() as conn:
            await conn.execute("SELECT 1")
    except (PoolTimeout, OperationalError):
        return _unavailable()
    return JSONResponse({"status": "ready"})


@router.get("/metrics")
async def metrics() -> Response:
    """Prometheus exposition for this process. No auth: expose it on a private network only."""
    body, content_type = render()
    return Response(body, media_type=content_type)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    configure_logging(settings.log_level)
    app.state.pool = await create_pool(settings)
    try:
        yield
    finally:
        await app.state.pool.close()


def create_app() -> FastAPI:
    app = FastAPI(lifespan=lifespan)
    app.include_router(router)
    return app
