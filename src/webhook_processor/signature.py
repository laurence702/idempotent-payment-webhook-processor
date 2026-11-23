"""S2: HMAC-SHA256 webhook signature verification with replay protection.

Scheme, checked against https://docs.stripe.com/webhooks (2026-11-22):
    Stripe-Signature: t=<unix_seconds>,v1=<hex>[,v1=<hex>...]
    signed string   = "<t>." + raw request body, bytes untouched
    signature       = lowercase hex HMAC-SHA256, key = the full secret string
Unknown entries (v0, secret=, ...) are ignored, as Stripe requires, so a v0-only header has
no usable signature. Several v1 entries appear while a secret is being rolled; one match is
enough.

The three failure classes exist for logs and metrics. The receiver must answer all of them
with the SAME 401 body: telling a caller which check failed shows an attacker whether a guess
at the timestamp or at the secret was the part that was wrong.
"""

import hashlib
import hmac
import re
from collections.abc import Sequence

_TIMESTAMP = re.compile(r"[0-9]{1,15}", re.ASCII)
_HEX_SHA256 = re.compile(r"[0-9a-fA-F]{64}", re.ASCII)


class SignatureError(Exception):
    """Base class. Messages never contain the header, body or any secret."""


class MalformedSignature(SignatureError):
    """Header missing or unparseable."""


class StaleTimestamp(SignatureError):
    """|now - t| exceeds the tolerance, in either direction."""


class SignatureMismatch(SignatureError):
    """No v1 entry matches the signature of any accepted secret."""


def _parse(header: str | None) -> tuple[int, list[bytes]]:
    if not header:
        raise MalformedSignature("missing signature header")
    timestamps: list[str] = []
    candidates: list[bytes] = []
    for entry in header.split(","):
        key, sep, value = entry.strip().partition("=")
        if not sep:
            raise MalformedSignature("entry without '='")
        if key == "t":
            timestamps.append(value)
        elif key == "v1":
            if not _HEX_SHA256.fullmatch(value):
                raise MalformedSignature("v1 is not 64 hex characters")
            candidates.append(value.lower().encode("ascii"))
        # any other key (v0, secret, destination, ...) is deliberately ignored
    if len(timestamps) != 1 or not _TIMESTAMP.fullmatch(timestamps[0]):
        raise MalformedSignature("expected exactly one numeric t")
    if not candidates:
        raise MalformedSignature("no v1 signature")
    return int(timestamps[0]), candidates


def verify_signature(
    raw_body: bytes,
    header: str | None,
    secrets: Sequence[str],
    now: int,
    tolerance: int,
) -> None:
    """Return None if valid, else raise a SignatureError. Pure: `now` is a parameter.

    `secrets` is the current secret first, then previous ones still accepted during rotation.
    The timestamp is part of the signed string, so an attacker cannot replay a captured body
    with a fresh `t`: the signature would no longer match.
    """
    t, candidates = _parse(header)
    if abs(now - t) > tolerance:
        raise StaleTimestamp("timestamp outside tolerance")

    signed = f"{t}.".encode("ascii") + raw_body
    matched = False
    for secret in secrets:
        expected = hmac.new(secret.encode(), signed, hashlib.sha256).hexdigest().encode("ascii")
        for candidate in candidates:
            # compare_digest, not ==. `==` on bytes stops at the first differing byte, so
            # the time it takes grows with the length of the correct prefix; an attacker who
            # can time responses recovers a valid signature one byte at a time. We also keep
            # looping after a match (no early return), so the time does not reveal which
            # secret or which v1 position was right.
            matched |= hmac.compare_digest(expected, candidate)
    if not matched:
        raise SignatureMismatch("no signature matches")
