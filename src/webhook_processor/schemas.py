"""S1: the webhook payload contract and the money rule."""

# TODO(you, S1)
#
# class PaymentEvent(BaseModel):
#     model_config = ConfigDict(strict=True, extra="forbid", frozen=True)
#     event_id: str            # constrain: 1..128 chars, safe charset. It becomes a DB key.
#     type: Literal["payment.succeeded", "payment.refunded"]
#     account_id: str
#     amount_minor: int        # INTEGER minor units (kobo/cents). strict=True means 12.5 and
#                              # "1250" are rejected, not coerced. Prove it with a test.
#     currency: str            # 3 uppercase letters; decide: allowlist (NGN, USD) or regex?
#     occurred_at: datetime    # timezone-aware only; naive datetimes are a bug waiting
#
#     refund sign rule: decide whether `payment.refunded` carries a positive amount and the
#     ledger negates it, or a negative amount. Whichever you pick, a model_validator enforces
#     it so the DB CHECK (migration 001) and the code can never disagree.
#
# def parse_event(raw_body: bytes) -> PaymentEvent:
#     """Parse AFTER signature verification, from the same bytes that were signed.
#     Raise a domain error (not ValidationError) so receiver.py maps it to a 400 and a
#     quarantine row without leaking pydantic internals to the caller."""
#
# Why strict + extra=forbid: a payments edge should fail closed on shape drift.
# Why the bytes, not a re-serialised dict: see receiver.py "raw body" note.
