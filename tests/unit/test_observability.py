import json
import logging
import socket
import sys
import urllib.error
import urllib.request

import pytest

from webhook_processor import metrics
from webhook_processor.logs import JsonFormatter, configure_logging


def record(msg: str = "hello", exc_info=None, **extra) -> logging.LogRecord:
    rec = logging.LogRecord(
        "webhook_processor.test", logging.WARNING, __file__, 1, msg, (), exc_info
    )
    for key, value in extra.items():
        setattr(rec, key, value)
    return rec


def test_log_line_is_one_json_object_with_the_context_fields():
    line = JsonFormatter().format(record(event_id="evt_1", outcome="accepted", status=200))
    assert "\n" not in line
    entry = json.loads(line)
    assert entry["level"] == "warning"
    assert entry["msg"] == "hello"
    assert (entry["event_id"], entry["outcome"], entry["status"]) == ("evt_1", "accepted", 200)
    assert entry["ts"].endswith("+00:00")


def test_extra_keys_outside_the_allow_list_never_reach_the_log():
    line = JsonFormatter().format(
        record(raw_body='{"card": "4242"}', stripe_signature="t=1,v1=abc", event_id="evt_1")
    )
    assert "4242" not in line
    assert "v1=abc" not in line
    assert json.loads(line)["event_id"] == "evt_1"


def test_exception_is_kept_inside_the_single_json_line():
    try:
        raise RuntimeError("boom")
    except RuntimeError:
        line = JsonFormatter().format(record(exc_info=sys.exc_info()))
    assert "RuntimeError: boom" in json.loads(line)["exc"]


def test_configure_logging_is_idempotent():
    configure_logging("debug")
    configure_logging("INFO")
    root = logging.getLogger()
    assert len(root.handlers) == 1
    assert isinstance(root.handlers[0].formatter, JsonFormatter)
    assert root.level == logging.INFO


def test_every_labelled_series_is_exposed_at_zero_before_any_traffic():
    body, content_type = metrics.render()
    text = body.decode()
    assert content_type.startswith("text/plain")
    for outcome in metrics.RECEIVER_OUTCOMES:
        assert f'webhook_receiver_requests_total{{outcome="{outcome}"}}' in text
    for result in metrics.WORKER_RESULTS:
        assert f'webhook_worker_messages_total{{result="{result}"}}' in text
    for name in (
        "webhook_relay_published_total",
        "webhook_relay_rejected_total",
        "webhook_relay_pass_failures_total",
        "webhook_relay_requeued_total",
        "webhook_inbox_stuck",
        "webhook_worker_delete_refused_total",
        "webhook_dlq_depth",
    ):
        assert f"\n{name} " in text


def test_serve_with_port_zero_starts_nothing(monkeypatch):
    calls = []

    def fake(*args, **kwargs):
        calls.append(args)
        return None, None

    monkeypatch.setattr(metrics, "start_http_server", fake)
    metrics.serve("127.0.0.1", 0)()
    assert calls == []
    metrics.serve("127.0.0.1", 9999)
    assert calls == [(9999,)]


def test_the_metrics_server_serves_the_registry_and_stops():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    stop = metrics.serve("127.0.0.1", port)
    url = f"http://127.0.0.1:{port}/metrics"
    try:
        with urllib.request.urlopen(url) as resp:  # noqa: S310
            assert b"webhook_receiver_requests_total" in resp.read()
    finally:
        stop()
    with pytest.raises(urllib.error.URLError):
        urllib.request.urlopen(url, timeout=2)  # noqa: S310


def test_created_series_are_not_exposed():
    assert "_created" not in metrics.render()[0].decode()
