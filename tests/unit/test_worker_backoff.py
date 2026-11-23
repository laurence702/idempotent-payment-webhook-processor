import pytest

from webhook_processor import worker
from webhook_processor.config import Settings

SETTINGS = Settings(
    _env_file=None,
    database_url="postgresql://user:<pw>@localhost:5432/db",
    webhook_secrets=["a" * 32],
    queue_name="q",
    dlq_name="q-dlq",
    worker_backoff_base_seconds=2,
    worker_backoff_cap_seconds=60,
)


@pytest.mark.parametrize(
    ("receives", "ceiling"), [(1, 2), (2, 4), (3, 8), (5, 32), (6, 60), (50, 60), (0, 2)]
)
def test_backoff_stays_within_the_exponential_ceiling_and_the_cap(receives, ceiling):
    values = {worker.backoff_seconds(receives, SETTINGS) for _ in range(300)}
    assert min(values) >= 0
    assert max(values) <= ceiling
    assert max(values) >= ceiling // 2  # jitter spreads across the range, not pinned at zero


class FakeSqs:
    def __init__(self, failed_ids):
        self.failed_ids = failed_ids
        self.entries = None

    def delete_message_batch(self, QueueUrl, Entries):
        self.entries = Entries
        failed = [{"Id": i, "SenderFault": False, "Code": "InternalError"} for i in self.failed_ids]
        return {
            "Successful": [{"Id": e["Id"]} for e in Entries if e["Id"] not in self.failed_ids],
            "Failed": failed,
        }


def msgs(n):
    return [{"MessageId": f"m{i}", "ReceiptHandle": f"r{i}"} for i in range(n)]


def test_delete_batch_reports_only_the_ids_sqs_refused():
    sqs = FakeSqs({"m1"})
    assert worker.delete_batch(sqs, "url", msgs(3)) == ["m1"]
    assert [e["ReceiptHandle"] for e in sqs.entries] == ["r0", "r1", "r2"]


def test_delete_batch_with_nothing_makes_no_call():
    sqs = FakeSqs(set())
    assert worker.delete_batch(sqs, "url", []) == []
    assert sqs.entries is None


def test_delete_batch_rejects_more_than_ten():
    with pytest.raises(ValueError):
        worker.delete_batch(FakeSqs(set()), "url", msgs(11))
