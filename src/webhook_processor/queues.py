"""SQS client and queue provisioning, shared by the relay and the worker."""

import json
from typing import Any

import boto3
from botocore.config import Config

from webhook_processor.config import Settings

# SQS keeps a message's original enqueue time when it moves to the DLQ, so a DLQ with the
# source's retention would expire redriven messages early. 14 days is the maximum.
DLQ_RETENTION_SECONDS = 1_209_600
# The relay holds row locks while it sends, so a call must not hang on boto3's 60 s defaults.
CONNECT_TIMEOUT_SECONDS = 3
READ_TIMEOUT_MARGIN_SECONDS = 10  # added to the long-poll wait
MAX_SQS_ATTEMPTS = 2


def make_sqs_client(settings: Settings) -> Any:
    key, secret = settings.aws_access_key_id, settings.aws_secret_access_key
    return boto3.client(
        "sqs",
        endpoint_url=settings.aws_endpoint_url,
        region_name=settings.aws_default_region,
        aws_access_key_id=key.get_secret_value() if key else None,
        aws_secret_access_key=secret.get_secret_value() if secret else None,
        config=Config(
            connect_timeout=CONNECT_TIMEOUT_SECONDS,
            read_timeout=settings.worker_wait_seconds + READ_TIMEOUT_MARGIN_SECONDS,
            retries={"total_max_attempts": MAX_SQS_ATTEMPTS, "mode": "standard"},
        ),
    )


def ensure_queues(sqs: Any, settings: Settings) -> str:
    """Create the DLQ, then the main queue with a redrive policy to it; return the main URL.

    create_queue is idempotent for identical attributes, so every process may call this at start.
    infra/terraform creates the same queues; tests/integration/test_terraform.py keeps them equal.
    """
    dlq_url = sqs.create_queue(
        QueueName=settings.dlq_name,
        Attributes={"MessageRetentionPeriod": str(DLQ_RETENTION_SECONDS)},
    )["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])["Attributes"][
        "QueueArn"
    ]
    redrive = {"deadLetterTargetArn": dlq_arn, "maxReceiveCount": settings.max_receive_count}
    # Compact, as Terraform's jsonencode writes it. LocalStack compares the policy as a string,
    # so the spaced json.dumps form makes create_queue reject a Terraform-built queue.
    policy = json.dumps(redrive, separators=(",", ":"))
    return sqs.create_queue(
        QueueName=settings.queue_name,
        Attributes={"RedrivePolicy": policy},
    )["QueueUrl"]
