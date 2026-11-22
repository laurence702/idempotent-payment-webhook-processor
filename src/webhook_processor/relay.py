"""S5: outbox relay. Moves rows from Postgres to SQS, at-least-once."""

# async def claim_batch(conn, n: int) -> list[OutboxRow]:
#     SELECT o.id, i.provider, i.event_id, i.raw_body
#       FROM outbox o JOIN webhook_inbox i ON i.id = o.inbox_id
#      WHERE o.published_at IS NULL
#      ORDER BY o.id LIMIT %s
#      FOR UPDATE OF o SKIP LOCKED
#     # SKIP LOCKED lets several relay processes run without blocking or double-claiming.
#     # Explain in a comment: what do you lose versus a plain FOR UPDATE? (ordering guarantees)
#     # Is strict ordering something this system needs at all? Say why or why not.
#
# def publish_batch(sqs, queue_url, rows) -> list[published_ids]:
#     send_message_batch, max 10 entries and 256 KB total per call.
#     RESPONSE HAS PARTIAL FAILURE: some entries in "Successful", some in "Failed", and the HTTP
#     call itself still returns 200. Only mark rows whose entry is in "Successful".
#     Message body: event_id + provider + the raw body (or an inbox id the worker re-reads?).
#         DECISION: fat message vs thin message. Trade-offs: size limit, one extra DB read per
#         message at scale, replay if inbox rows are pruned. Pick and write it down.
#
# async def run_once(pool, sqs, settings) -> int:
#     async with transaction(pool) as conn:
#         rows = await claim_batch(conn, settings.relay_batch_size)
#         ok = publish_batch(...)
#         UPDATE outbox SET published_at = now() WHERE id = ANY(ok_ids)
#     return len(ok)
#
# THE CRASH WINDOW (the thing to be able to explain in an interview):
#   publish succeeded, process dies BEFORE the UPDATE commits. On restart the row is
#   unpublished again, so it is sent a second time. That is fine only because the worker is
#   idempotent (ledger UNIQUE). Which invariant does this lean on? Why can we not make the
#   publish and the commit atomic, and what would "exactly-once" cost?
#
# async def run_forever(...): loop run_once; if returned 0, sleep with jitter (poll interval vs
#     latency vs idle DB load: pick a number and justify). Handle SIGTERM: finish the batch, exit.
