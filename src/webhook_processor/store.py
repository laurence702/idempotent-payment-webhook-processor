"""Receiver-side idempotency store: claim an event once, quarantine what is refused."""

import hashlib
import re
from enum import StrEnum
from typing import Literal

from psycopg import AsyncConnection

QUARANTINE_EXCERPT_CHARS = 256
_REDACTION_WINDOW = 512  # redact before cutting, so a digit run straddling the cut is still caught
_LONG_DIGITS = re.compile(r"\d{12,}")  # card-number shaped; ids and amounts are shorter
_MAX_EVENT_ID_CHARS = 128

QuarantineReason = Literal["payload_conflict", "malformed", "poison", "object_conflict"]


class ClaimResult(StrEnum):
    NEW = "new"  # first time (provider, event_id) is seen: inbox and outbox rows written
    DUPLICATE = "duplicate"  # seen before with the SAME payload hash: safe replay, ack, do nothing
    CONFLICT = "conflict"  # seen before with a DIFFERENT hash: provider bug or attack


class InvariantViolation(Exception):
    """The database contradicted an assumption the store relies on. Never swallowed."""


def hash_payload(raw_body: bytes) -> bytes:
    """sha256 of the bytes as received. Hashing parsed or re-serialised JSON would make two
    different byte strings look equal, and the signature covers the bytes, not the parse."""
    return hashlib.sha256(raw_body).digest()


# One INSERT ... ON CONFLICT DO NOTHING, not SELECT-then-INSERT: the unique index makes a concurrent
# claim wait for the winner's transaction, where two SELECTs would both see nothing and both insert.
# The follow-up SELECT sees the winner's commit only under READ COMMITTED, which db.py pins.
async def claim_event(
    conn: AsyncConnection,
    provider: str,
    event_id: str,
    payload_hash: bytes,
    raw_body: str,
) -> ClaimResult:
    """Run inside the caller's transaction (``db.transaction``): the caller commits, and only
    then acknowledges the provider (invariant 4)."""
    cur = await conn.execute(
        "INSERT INTO webhook_inbox (provider, event_id, payload_hash, raw_body) "
        "VALUES (%s, %s, %s, %s) "
        "ON CONFLICT (provider, event_id) DO NOTHING "
        "RETURNING id",
        (provider, event_id, payload_hash, raw_body),
    )
    row = await cur.fetchone()
    if row is not None:
        # Same transaction as the inbox row: neither exists without the other.
        await conn.execute("INSERT INTO outbox (inbox_id) VALUES (%s)", (row[0],))
        return ClaimResult.NEW

    cur = await conn.execute(
        "SELECT payload_hash FROM webhook_inbox WHERE provider = %s AND event_id = %s",
        (provider, event_id),
    )
    existing = await cur.fetchone()
    if existing is None:
        raise InvariantViolation(
            "conflicting inbox row not visible after ON CONFLICT; "
            "isolation level must be READ COMMITTED and inbox rows must not be pruned mid-window"
        )
    return ClaimResult.DUPLICATE if bytes(existing[0]) == payload_hash else ClaimResult.CONFLICT


def safe_excerpt(raw_body: bytes) -> str:
    """The only text of a rejected body that may be stored: the first 256 characters, with runs
    of 12 or more digits (card-number shaped) replaced. Enforced here, not left to callers."""
    text = raw_body.decode("utf-8", errors="replace")[:_REDACTION_WINDOW]
    return _LONG_DIGITS.sub("[digits]", text)[:QUARANTINE_EXCERPT_CHARS]


# Writes on the caller's connection and commits nothing. A CONFLICT quarantine row commits on the
# claim's transaction and a malformed one on its own; either way it is durable before the 4xx.
async def quarantine(
    conn: AsyncConnection,
    provider: str,
    event_id: str | None,
    reason: QuarantineReason,
    raw_body: bytes,
) -> None:
    """Record a refused delivery: reason, hash, length and a redacted excerpt, never the body."""
    await conn.execute(
        "INSERT INTO quarantine "
        "(provider, event_id, reason, payload_hash, body_bytes, body_excerpt) "
        "VALUES (%s, %s, %s, %s, %s, %s)",
        (
            provider,
            event_id[:_MAX_EVENT_ID_CHARS] if event_id is not None else None,
            reason,
            hash_payload(raw_body),
            len(raw_body),
            safe_excerpt(raw_body),
        ),
    )
