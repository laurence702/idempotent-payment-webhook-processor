"""One-line JSON logs on stderr for the receiver, relay and worker.

Context goes in ``extra=`` under the keys in ``FIELDS``; any other extra key is dropped, so a
careless call cannot put a raw body or a signature header into the log.
"""

import json
import logging
import sys
from datetime import UTC, datetime

FIELDS = (
    "outcome",
    "status",
    "provider",
    "event_id",
    "inbox_id",
    "outbox_id",
    "message_id",
    "count",
    "requeued",
    "stuck",
    "code",
)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        entry: dict[str, object] = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname.lower(),
            "logger": record.name,
            "msg": record.getMessage(),
        }
        for key in FIELDS:
            value = getattr(record, key, None)
            if value is not None:
                entry[key] = value
        if record.exc_info:
            entry["exc"] = self.formatException(record.exc_info)
        return json.dumps(entry, default=str)


def configure_logging(level: str = "INFO") -> None:
    """Replace the root handlers with one JSON handler. Idempotent."""
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level.upper())
