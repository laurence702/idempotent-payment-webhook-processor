"""S3: the receiver-side idempotency store. The heart of the project."""

import hashlib
import re
from enum import StrEnum
from typing import Literal

from psycopg import AsyncConnection

QUARANTINE_EXCERPT_CHARS = 256
_REDACTION_WINDOW = 512  # redact before cutting, so a digit run straddling the cut is still caught
_LONG_DIGITS = re.compile(r"\d{12,}")  # card-number shaped; ids and amounts are shorter
_MAX_EVENT_ID_CHARS = 128

QuarantineReason = Literal["payload_conflict", "malformed", "poison"]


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


# ---- Why one INSERT ... ON CONFLICT DO NOTHING, and not "SELECT, then INSERT" ----------------
#
# Two identical requests arrive at the same instant.
#
# * What does the second INSERT do while the first transaction is still open?
#   The unique index finds an entry written by a transaction that has not finished, so the
#   database cannot yet say "duplicate" or "free". The second INSERT waits on the first
#   transaction (a lock wait, not an error and not a spin in our code). tests/integration
#   test_second_claim_waits_for_first_open_transaction shows it blocked.
#
# * If the first transaction ROLLS BACK, what does the second one do?
#   The first row is dead, the key is free, and the second INSERT proceeds and wins: NEW.
#   The event is not lost because the first request never acknowledged the provider (invariant
#   4). If the first transaction COMMITS instead, the second INSERT does nothing and returns
#   no row, and we go to step 3.
#
# * Why is the SELECT in step 3 safe under READ COMMITTED, and what do we rely on?
#   Three things. (a) The INSERT only returns after the winner's transaction has finished, so
#   when step 3 runs the winner's row is committed. (b) READ COMMITTED takes a NEW snapshot for
#   every statement, so the SELECT sees that commit. (c) Inbox rows are not deleted inside the
#   dedupe window. A REPEATABLE READ transaction would keep the snapshot from its first
#   statement and might not see the row, so db.py pins READ COMMITTED on every connection.
#   If the row is still missing we raise InvariantViolation instead of guessing.
#
# * Why is "SELECT first, INSERT if missing" wrong even inside a transaction?
#   Both requests SELECT, both see nothing (neither has committed), both INSERT. A transaction
#   gives each its own consistent view; it does not make the check and the write one atomic
#   step across requests, and there is no row to lock yet. Without the unique constraint both
#   rows land; with it, the loser gets an error to catch and retry rather than a clean answer.
#   S9's pgbench compares this with select-then-insert and with an advisory lock.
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
        # We won. The outbox row joins the same transaction, so there is no state in which an
        # inbox row exists without an outbox row (nothing to publish) or the reverse.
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


# Transaction choice: ``quarantine`` writes on the connection it is given and commits nothing.
# For CONFLICT, claim_event has written nothing else, so the receiver commits the quarantine row
# on that same transaction BEFORE answering 409: the refusal is durable (invariant 5) and there
# is no second atomic unit to coordinate. For malformed input there is no claim at all, so the
# receiver opens a transaction just for this row. What must be atomic: the row is durable before
# the 4xx is sent. What need not be: it does not have to commit together with any inbox row.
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
