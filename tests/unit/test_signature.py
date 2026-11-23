"""S2: signature verification. The signer here is independent of production code."""

import hashlib
import hmac

import pytest

from webhook_processor.signature import (
    MalformedSignature,
    SignatureError,
    SignatureMismatch,
    StaleTimestamp,
    verify_signature,
)

SECRET = "s" * 32
PREVIOUS = "p" * 32
BODY = b'{"id":"evt_1","type":"payment_intent.succeeded"}'
NOW = 1_800_000_000
TOLERANCE = 300


def sign(body: bytes, secret: str, t: int) -> str:
    """Hex HMAC-SHA256 of "{t}." + body, built from the Stripe docs, not from production."""
    return hmac.new(secret.encode(), f"{t}.".encode() + body, hashlib.sha256).hexdigest()


def header(body: bytes = BODY, secret: str = SECRET, t: int = NOW) -> str:
    return f"t={t},v1={sign(body, secret, t)}"


def check(raw: bytes = BODY, hdr: str | None = None, secrets=(SECRET,), now: int = NOW) -> None:
    verify_signature(raw, header() if hdr is None else hdr, list(secrets), now, TOLERANCE)


def test_valid_signature_passes():
    assert check() is None


def test_wrong_secret_raises_mismatch():
    with pytest.raises(SignatureMismatch):
        check(hdr=header(secret="x" * 32))


def test_one_byte_body_tamper_raises_mismatch():
    tampered = BODY[:-1] + b"!"
    with pytest.raises(SignatureMismatch):
        check(raw=tampered)


def test_timestamp_inside_tolerance_passes():
    t = NOW - TOLERANCE  # exactly on the boundary is still accepted
    check(hdr=header(t=t))
    check(hdr=header(t=NOW + TOLERANCE))


def test_timestamp_one_second_outside_tolerance_raises_stale():
    with pytest.raises(StaleTimestamp):
        check(hdr=header(t=NOW - TOLERANCE - 1))


def test_future_timestamp_outside_tolerance_raises_stale():
    with pytest.raises(StaleTimestamp):
        check(hdr=header(t=NOW + TOLERANCE + 1))


def test_missing_header_raises_malformed():
    with pytest.raises(MalformedSignature):
        verify_signature(BODY, None, [SECRET], NOW, TOLERANCE)
    with pytest.raises(MalformedSignature):
        verify_signature(BODY, "", [SECRET], NOW, TOLERANCE)


GOOD = sign(BODY, SECRET, NOW)


@pytest.mark.parametrize(
    "bad",
    [
        f"v1={GOOD}",  # no t
        f"t={NOW}",  # no v1
        f"t=abc,v1={GOOD}",  # t not a number
        f"t=-5,v1={GOOD}",  # negative t
        f"t=+{NOW},v1={GOOD}",  # int() would accept the sign
        f"t={NOW},v1=",  # empty signature
        f"t={NOW},v1=zz{GOOD[2:]}",  # right length, not hex
        f"t={NOW},v1={GOOD[:-2]}",  # wrong length
        f"t={NOW},t={NOW},v1={GOOD}",  # two timestamps are ambiguous
        f"t={NOW},v1",  # entry without '='
        f"t={NOW},v1={GOOD}é",  # non-ASCII must not crash compare_digest
        ",,,",
        "garbage",
    ],
)
def test_garbage_header_variants_raise_malformed(bad):
    with pytest.raises(MalformedSignature):
        check(hdr=bad)


def test_previous_secret_still_accepted_during_rotation():
    check(hdr=header(secret=PREVIOUS), secrets=(SECRET, PREVIOUS))
    with pytest.raises(SignatureMismatch):  # and not once it is dropped from the list
        check(hdr=header(secret=PREVIOUS), secrets=(SECRET,))


def test_multiple_v1_values_any_match_passes():
    wrong = sign(BODY, "x" * 32, NOW)
    check(hdr=f"t={NOW},v1={wrong},v1={sign(BODY, SECRET, NOW)}")
    check(hdr=f"t={NOW},v1={sign(BODY, SECRET, NOW)},v1={wrong}")  # order does not matter


def test_unknown_entries_and_v0_are_ignored():
    # Stripe: parsers must accept unknown entries; v0 is not valid for verification.
    good = sign(BODY, SECRET, NOW)
    check(hdr=f"t={NOW},v0={good},v1={good},secret=whsec_xxx,foo=bar")
    with pytest.raises(MalformedSignature):  # a v0-only header has no usable signature
        check(hdr=f"t={NOW},v0={good}")


def test_replay_with_fresh_timestamp_and_old_signature_fails():
    old = sign(BODY, SECRET, NOW - 10_000)
    with pytest.raises(SignatureMismatch):  # fresh t, signature made over the old t
        check(hdr=f"t={NOW},v1={old}")


def test_uppercase_hex_is_accepted():
    check(hdr=f"t={NOW},v1={sign(BODY, SECRET, NOW).upper()}")


def test_all_failures_share_a_base_class():
    for exc in (MalformedSignature, StaleTimestamp, SignatureMismatch):
        assert issubclass(exc, SignatureError)
