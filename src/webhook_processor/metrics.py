"""Prometheus metrics for the receiver, relay and worker (ADR 0001 decision 9).

One registry per process. The receiver, relay and worker each serve it from a small exposition
server on their own port, so nothing about metrics is reachable on the public webhook port.
"""

from collections.abc import Callable

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    REGISTRY,
    Counter,
    Gauge,
    disable_created_metrics,
    generate_latest,
    start_http_server,
)

# The *_created series double the series count and nothing here reads them.
disable_created_metrics()

RECEIVER_OUTCOMES = (
    "accepted",
    "duplicate",
    "conflict",
    "unauthorized",
    "too_large",
    "malformed",
    "ignored",
    "unavailable",
    "internal_error",
)
WORKER_RESULTS = ("processed", "duplicate", "conflict", "poison", "retried")

receiver_requests = Counter(
    "webhook_receiver_requests",
    "Webhook deliveries answered by the receiver, by outcome.",
    ["outcome"],
)

relay_published = Counter(
    "webhook_relay_published",
    "Outbox rows SQS accepted and the relay marked published.",
)
relay_rejected = Counter(
    "webhook_relay_rejected",
    "Outbox rows SQS listed as failed in a batch; they stay unpublished and are retried.",
)
relay_pass_failures = Counter(
    "webhook_relay_pass_failures",
    "Relay passes that raised and rolled back (database or SQS call error).",
)

relay_requeued = Counter(
    "webhook_relay_requeued",
    "Events sent long ago, still unapplied, that the relay marked to be sent again.",
)
inbox_stuck = Gauge(
    "webhook_inbox_stuck",
    "Unapplied events out of automatic retries at the relay's last sweep; each needs a person.",
)

worker_messages = Counter(
    "webhook_worker_messages",
    "Messages handled by the worker, by result. 'retried' means rolled back and left for "
    "redelivery; 'poison' and 'conflict' mean written to quarantine and deleted (never the DLQ).",
    ["result"],
)
worker_delete_refused = Counter(
    "webhook_worker_delete_refused",
    "Committed messages SQS refused to delete; each is redelivered and absorbed as a duplicate.",
)
dlq_depth = Gauge(
    "webhook_dlq_depth",
    "ApproximateNumberOfMessages on the DLQ at the worker's last check. Holds repeated "
    "transient failures only; poison goes to quarantine.",
)
dlq_depth_checked = Gauge(
    "webhook_dlq_depth_checked_timestamp_seconds",
    "Unix time of the last successful DLQ depth check; a stale value means the gauge is stale.",
)

# Pre-create every labelled series so a scrape shows zeros instead of missing series, which
# rate() and absent() alerts would otherwise misread.
for _outcome in RECEIVER_OUTCOMES:
    receiver_requests.labels(_outcome)
for _result in WORKER_RESULTS:
    worker_messages.labels(_result)


def render() -> tuple[bytes, str]:
    return generate_latest(REGISTRY), CONTENT_TYPE_LATEST


def serve(host: str, port: int) -> Callable[[], None]:
    """Start the exposition server on a daemon thread and return a function that stops it.
    Port 0 disables it."""
    if not port:
        return lambda: None
    server, thread = start_http_server(port, addr=host)

    def stop() -> None:
        server.shutdown()
        server.server_close()
        thread.join()

    return stop
