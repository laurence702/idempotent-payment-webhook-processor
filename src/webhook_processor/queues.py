"""SQS client and queue provisioning, shared by the relay and the worker."""

import json
from typing import Any

import boto3

from webhook_processor.config import Settings


def make_sqs_client(settings: Settings) -> Any:
    key, secret = settings.aws_access_key_id, settings.aws_secret_access_key
    return boto3.client(
        "sqs",
        endpoint_url=settings.aws_endpoint_url,
        region_name=settings.aws_default_region,
        aws_access_key_id=key.get_secret_value() if key else None,
        aws_secret_access_key=secret.get_secret_value() if secret else None,
    )


def ensure_queues(sqs: Any, settings: Settings) -> str:
    """Create the DLQ, then the main queue with a redrive policy to it; return the main URL.

    create_queue is idempotent for identical attributes, so every process may call this at start.
    """
    dlq_url = sqs.create_queue(QueueName=settings.dlq_name)["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])["Attributes"][
        "QueueArn"
    ]
    redrive = {"deadLetterTargetArn": dlq_arn, "maxReceiveCount": settings.max_receive_count}
    return sqs.create_queue(
        QueueName=settings.queue_name,
        Attributes={"RedrivePolicy": json.dumps(redrive)},
    )["QueueUrl"]
