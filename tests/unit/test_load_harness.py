"""Unit tests for the deterministic load generator."""

import hashlib
import hmac
import json

from load.generator import generate_dataset, sign_payload, write_dataset


def test_generator_is_byte_identical_for_same_seed(tmp_path):
    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"

    stream_a, expected_a = generate_dataset(
        seed=1337, events=100, unique=40, malformed_pct=10.0, conflict_pct=5.0
    )
    stream_b, expected_b = generate_dataset(
        seed=1337, events=100, unique=40, malformed_pct=10.0, conflict_pct=5.0
    )

    events_a, exp_file_a = write_dataset(dir_a, stream_a, expected_a)
    events_b, exp_file_b = write_dataset(dir_b, stream_b, expected_b)

    assert events_a.read_bytes() == events_b.read_bytes()
    assert exp_file_a.read_bytes() == exp_file_b.read_bytes()


def test_generator_counts_and_currency_totals_match_stream():
    stream, expected = generate_dataset(
        seed=7, events=50, unique=20, malformed_pct=10.0, conflict_pct=10.0
    )

    assert len(stream) == 50
    assert expected["events"] == 50
    assert expected["unique_events"] == 20
    assert expected["malformed_count"] == 5
    assert expected["conflict_count"] == 5
    assert expected["duplicate_deliveries"] == 20
    assert expected["expected_quarantine_count"] == 10
    assert len(expected["event_ids"]) == 20

    # Recompute expected sum directly from the "new" deliveries.
    total = 0
    for item in stream:
        if item.kind != "new":
            continue
        parsed = json.loads(item.raw_body)
        obj = parsed["data"]["object"]
        if parsed["type"] == "payment_intent.succeeded":
            total += obj["amount"]
        else:
            total -= obj["amount_refunded"]
    assert expected["expected_total_minor"] == total
    assert sum(expected["expected_totals_by_currency"].values()) == total
    assert sum(expected["expected_counts_by_currency"].values()) == 20


def test_sign_payload_matches_stripe_format():
    body = b'{"id":"evt_1"}'
    secret = "whsec_test_secret_at_least_32_characters"
    header = sign_payload(body, secret, 1_764_547_200)
    expected_mac = hmac.new(
        secret.encode(), b'1764547200.{"id":"evt_1"}', hashlib.sha256
    ).hexdigest()
    assert header == f"t=1764547200,v1={expected_mac}"
