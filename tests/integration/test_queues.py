"""Queue provisioning against LocalStack (`make up`)."""

import json

import pytest

from webhook_processor.queues import ensure_queues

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
