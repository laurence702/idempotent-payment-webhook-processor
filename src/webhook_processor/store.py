"""S3: the receiver-side idempotency store. The heart of the project."""

# class ClaimResult(StrEnum):
#     NEW        # first time we have seen (provider, event_id): inbox + outbox rows written
#     DUPLICATE  # seen before, SAME payload hash: safe replay, ack it, do nothing
#     CONFLICT   # seen before, DIFFERENT payload hash: provider bug or attack, quarantine + 409
#
# async def claim_event(conn, provider: str, event_id: str,
#                       payload_hash: bytes, raw_body: str) -> ClaimResult:
#     """Runs inside the caller's transaction (db.transaction)."""
#
#     1. INSERT INTO webhook_inbox (provider, event_id, payload_hash, raw_body)
#        VALUES (...) ON CONFLICT (provider, event_id) DO NOTHING RETURNING id
#
#     2. if a row came back  -> we won. In the SAME transaction:
#            INSERT INTO outbox (inbox_id) VALUES (<id>)
#            return NEW
#
#     3. no row came back -> someone already has it. Read their hash:
#            SELECT payload_hash FROM webhook_inbox WHERE provider=.. AND event_id=..
#        equal -> DUPLICATE, different -> CONFLICT.
#
# ---- THINK BEFORE YOU CODE (your answer to my S0 question lives here) ----
# Two identical requests arrive at the same instant, both pass step 1's planner.
#   * What does the second INSERT do while the first transaction is still open?
#     (look up how unique-index conflicts interact with an uncommitted row.)
#   * If the first transaction ROLLS BACK, what does the second one do?
#   * Why is the SELECT in step 3 safe under READ COMMITTED here, and what ordering
#     guarantee are you relying on?
#   * Why is "SELECT first, INSERT if missing" wrong even inside a transaction?
# Write the answers as a comment block above claim_event. S9's pgbench compares this
# against select-then-insert and an advisory lock, so be ready to defend the choice with data.
#
# def hash_payload(raw_body: bytes) -> bytes: sha256 digest. Hash the BYTES RECEIVED.
#
# async def quarantine(conn, provider, event_id, reason, body_excerpt) -> None:
#     """Bounded and safe (see migration comment). Called for CONFLICT and malformed input.
#     Decide: does quarantine write share the request transaction? If the request is rejected
#     with 409, the tx that would hold the quarantine row is not the one that committed
#     anything else. Think through what must be atomic here and what need not be."""
