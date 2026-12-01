"""Deterministic signed-event generator and source of truth for load/reconcile.py.

One seeded RNG and no clock-based ids, so identical arguments produce byte-identical
events.jsonl and expected.json files. Signing uses its own stdlib HMAC code, not src/.
"""

import argparse
import hashlib
import hmac
import json
import random
from dataclasses import dataclass
from pathlib import Path

CURRENCIES = ("USD", "EUR", "GBP", "NGN")
BASE_CREATED_EPOCH = 1_764_547_200  # 2025-12-01T00:00:00Z, fixed for deterministic output
PROVIDER = "stripe"


@dataclass(frozen=True)
class GeneratedEvent:
    kind: str  # "new" | "duplicate" | "malformed" | "conflict"
    event_id: str | None
    raw_body: str


def sign_payload(raw_body: bytes, secret: str, timestamp: int) -> str:
    """Compute a Stripe-Signature header value using stdlib HMAC-SHA256."""
    signed = f"{timestamp}.".encode("ascii") + raw_body
    mac = hmac.new(secret.encode(), signed, hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={mac}"


def _build_valid_event(
    rng: random.Random,
    seed: int,
    index: int,
) -> tuple[str, str, int, str]:
    """Return (event_id, raw_json, signed_amount_minor, currency)."""
    event_id = f"evt_{seed}_{index:07d}"
    currency = rng.choice(CURRENCIES)
    customer = f"cus_{seed}_{rng.randrange(1, 500):04d}"
    amount = rng.randint(100, 500_000)
    is_refund = rng.random() < 0.2
    created = BASE_CREATED_EPOCH + index

    if is_refund:
        payload = {
            "id": event_id,
            "type": "charge.refunded",
            "created": created,
            "data": {
                "object": {
                    "id": f"ch_{seed}_{index:07d}",
                    "amount_refunded": amount,
                    "currency": currency.lower(),
                    "customer": customer,
                }
            },
        }
        signed_amount = -amount
    else:
        payload = {
            "id": event_id,
            "type": "payment_intent.succeeded",
            "created": created,
            "data": {
                "object": {
                    "id": f"pi_{seed}_{index:07d}",
                    "amount": amount,
                    "currency": currency.lower(),
                    "customer": customer,
                }
            },
        }
        signed_amount = amount

    raw_json = json.dumps(payload, separators=(",", ":"), sort_keys=True)
    return event_id, raw_json, signed_amount, currency


def _build_malformed_body(rng: random.Random, index: int) -> str:
    variants = (
        "{not valid json",
        '{"id":"evt_bad","type":"payment_intent.succeeded","created":"not-an-int"}',
        '{"id":"evt_bad","type":"payment_intent.succeeded","created":1764547200,"data":{"object":{"id":"pi_1","amount":0,"currency":"usd","customer":"cus_1"}}}',
        '{"id":"evt_bad","type":"charge.refunded","created":1764547200,"data":{"object":{"id":"ch_1","amount_refunded":100,"currency":"zzz","customer":"cus_1"}}}',
    )
    return variants[(index + rng.randrange(len(variants))) % len(variants)]


def generate_dataset(
    *,
    seed: int,
    events: int,
    unique: int | None = None,
    malformed_pct: float = 0.0,
    conflict_pct: float = 0.0,
) -> tuple[list[GeneratedEvent], dict]:
    """Generate deterministic webhook deliveries and the expected oracle summary."""
    if events <= 0:
        raise ValueError("--events must be positive")
    if not (0.0 <= malformed_pct <= 100.0):
        raise ValueError("--malformed-pct must be between 0 and 100")
    if not (0.0 <= conflict_pct <= 100.0):
        raise ValueError("--conflict-pct must be between 0 and 100")
    if malformed_pct + conflict_pct > 100.0:
        raise ValueError("malformed_pct + conflict_pct must not exceed 100")

    rng = random.Random(seed)
    malformed_count = round(events * malformed_pct / 100.0)
    conflict_count = round(events * conflict_pct / 100.0)
    valid_deliveries = events - malformed_count - conflict_count
    if valid_deliveries <= 0 and (unique is None or unique > 0):
        raise ValueError("at least one valid delivery is required")

    target_unique = valid_deliveries if unique is None else unique
    if target_unique < 1 or target_unique > valid_deliveries:
        raise ValueError(f"--unique must be between 1 and {valid_deliveries} valid deliveries")

    unique_pool: list[tuple[str, str, int, str]] = []
    totals_by_currency: dict[str, int] = {c: 0 for c in CURRENCIES}
    counts_by_currency: dict[str, int] = {c: 0 for c in CURRENCIES}
    event_ids: list[str] = []

    for idx in range(target_unique):
        ev = _build_valid_event(rng, seed, idx)
        unique_pool.append(ev)
        event_ids.append(ev[0])
        totals_by_currency[ev[3]] += ev[2]
        counts_by_currency[ev[3]] += 1

    stream: list[GeneratedEvent] = []
    # Emit every unique event once first so conflicts and duplicates always follow an initial claim.
    for ev_id, raw_json, _, _ in unique_pool:
        stream.append(GeneratedEvent(kind="new", event_id=ev_id, raw_body=raw_json))

    duplicate_count = valid_deliveries - target_unique
    extras: list[GeneratedEvent] = []
    for _ in range(duplicate_count):
        ev_id, raw_json, _, _ = rng.choice(unique_pool)
        extras.append(GeneratedEvent(kind="duplicate", event_id=ev_id, raw_body=raw_json))

    for i in range(malformed_count):
        extras.append(
            GeneratedEvent(
                kind="malformed",
                event_id=None,
                raw_body=_build_malformed_body(rng, i),
            )
        )

    for i in range(conflict_count):
        ev_id, raw_json, _, _ = rng.choice(unique_pool)
        obj = json.loads(raw_json)
        inner = obj["data"]["object"]
        if "amount" in inner:
            inner["amount"] = inner["amount"] + 1 + (i % 100)
        else:
            inner["amount_refunded"] = inner["amount_refunded"] + 1 + (i % 100)
        conflict_json = json.dumps(obj, separators=(",", ":"), sort_keys=True)
        extras.append(GeneratedEvent(kind="conflict", event_id=ev_id, raw_body=conflict_json))

    rng.shuffle(extras)
    stream.extend(extras)

    expected = {
        "seed": seed,
        "provider": PROVIDER,
        "events": events,
        "unique_events": target_unique,
        "duplicate_deliveries": duplicate_count,
        "malformed_count": malformed_count,
        "conflict_count": conflict_count,
        "expected_quarantine_count": malformed_count + conflict_count,
        "expected_total_minor": sum(totals_by_currency.values()),
        "expected_totals_by_currency": totals_by_currency,
        "expected_counts_by_currency": counts_by_currency,
        "event_ids": event_ids,
    }
    return stream, expected


def write_dataset(
    out_dir: Path,
    stream: list[GeneratedEvent],
    expected: dict,
) -> tuple[Path, Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    events_path = out_dir / "events.jsonl"
    expected_path = out_dir / "expected.json"

    with events_path.open("w", encoding="utf-8", newline="\n") as fh:
        for item in stream:
            fh.write(
                json.dumps(
                    {"kind": item.kind, "event_id": item.event_id, "body": item.raw_body},
                    separators=(",", ":"),
                )
                + "\n"
            )

    expected_path.write_text(
        json.dumps(expected, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return events_path, expected_path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--events", type=int, required=True)
    parser.add_argument("--unique", type=int, default=None)
    parser.add_argument("--malformed-pct", type=float, default=0.0)
    parser.add_argument("--conflict-pct", type=float, default=0.0)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()

    stream, expected = generate_dataset(
        seed=args.seed,
        events=args.events,
        unique=args.unique,
        malformed_pct=args.malformed_pct,
        conflict_pct=args.conflict_pct,
    )
    events_path, expected_path = write_dataset(args.out, stream, expected)
    print(f"wrote {len(stream)} events to {events_path} and {expected_path}")


if __name__ == "__main__":
    main()
