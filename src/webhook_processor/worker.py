"""S6: SQS consumer. Applies the ledger effect exactly once, retries, dead-letters."""

# class Outcome(StrEnum): APPLIED | DUPLICATE_EFFECT | POISON
# class TransientError(Exception): ...   # retry later: DB timeout, connection reset
#
# async def handle_message(conn, body: str) -> Outcome:
#     """Pure-ish unit of work. This exact function is what a Lambda handler would wrap,
#     so keep SQS and boto3 OUT of it."""
#
#     1. parse body -> PaymentEvent. Failure => POISON (retrying a malformed body forever
#        helps nobody). Do not raise TransientError for it.
#     2. in one transaction:
#            INSERT INTO ledger_entries (provider,event_id,account_id,amount_minor,currency)
#            VALUES (...) ON CONFLICT (provider, event_id) DO NOTHING RETURNING id
#            -> row: APPLIED;  no row: DUPLICATE_EFFECT (already applied, still success)
#            UPDATE webhook_inbox SET status='processed' WHERE provider=.. AND event_id=..
#     3. commit. ONLY THEN the caller deletes the SQS message.
#
# async def run_worker(pool, sqs, settings):
#     loop:
#         msgs = receive_message(MaxNumberOfMessages=10, WaitTimeSeconds=20)   # long poll
#         for each message (process concurrently up to a bound you choose):
#             APPLIED / DUPLICATE_EFFECT -> delete_message
#             TransientError -> do NOT delete. Set visibility timeout with exponential backoff
#                 + jitter: delay = random(0, min(cap, base * 2**receive_count)); via
#                 change_message_visibility. Why jitter? (thundering herd when the DB recovers)
#             POISON -> quarantine row, then delete (or let redrive move it). Decide which, and
#                 how the DLQ's maxReceiveCount (settings.max_receive_count) interacts.
#         delete_message_batch where possible; same partial-failure rule as send_message_batch.
#
# Visibility timeout vs processing time: if processing outlasts the timeout, SQS redelivers
# while you are still working -> a concurrent duplicate. Which constraint protects you?
#
# def lambda_handler(event, context):   # S8 thin wrapper, returns {"batchItemFailures": [...]}
#     so one bad record does not force the whole batch to retry (ReportBatchItemFailures).
#     NOTE: LocalStack does not enforce real Lambda scaling; we never claim Lambda numbers.
#
# Graceful shutdown: on SIGTERM stop receiving, finish in-flight, exit. Test it (S9 chaos).
