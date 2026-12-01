"""Queue provisioning against LocalStack (`make up`)."""

import json

import pytest

from webhook_processor.queues import DLQ_RETENTION_SECONDS, ensure_queues

pytestmark = pytest.mark.integration


def test_ensure_queues_wires_the_dlq_with_the_configured_max_receive_count(
    sqs, sqs_settings, queue_url
):
    attrs = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["RedrivePolicy"])
    policy = json.loads(attrs["Attributes"]["RedrivePolicy"])
    assert policy["maxReceiveCount"] == sqs_settings.max_receive_count
    assert policy["deadLetterTargetArn"].endswith(f":{sqs_settings.dlq_name}")


def test_ensure_queues_is_idempotent(sqs, sqs_settings, queue_url):
    assert ensure_queues(sqs, sqs_settings) == queue_url


def test_dlq_outlives_the_main_queue(sqs, sqs_settings, queue_url):
    def retention(url: str) -> int:
        attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["MessageRetentionPeriod"])
        return int(attrs["Attributes"]["MessageRetentionPeriod"])

    dlq_url = sqs.get_queue_url(QueueName=sqs_settings.dlq_name)["QueueUrl"]
    assert retention(dlq_url) == DLQ_RETENTION_SECONDS
    assert retention(dlq_url) > retention(queue_url)
