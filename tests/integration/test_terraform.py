"""infra/terraform against LocalStack (`make up`, terraform on PATH). Run with `make tf-check`.

Terraform and ensure_queues must build the same queues: the app calls ensure_queues at start,
and on real SQS create_queue refuses an existing name whose attributes differ.
"""

import os
import shutil
import subprocess
import uuid
from pathlib import Path

import pytest

from webhook_processor.queues import ensure_queues

pytestmark = [pytest.mark.integration, pytest.mark.terraform]

TF_DIR = Path(__file__).resolve().parents[2] / "infra" / "terraform"
# Names, ARNs, URLs, timestamps and live counts differ between any two queues.
IGNORED = {
    "QueueArn",
    "CreatedTimestamp",
    "LastModifiedTimestamp",
    "ApproximateNumberOfMessages",
    "ApproximateNumberOfMessagesNotVisible",
    "ApproximateNumberOfMessagesDelayed",
}


def comparable(sqs, url: str, dlq_arn: str) -> dict:
    """Attributes as stored, the DLQ ARN masked. The policy stays a raw string: the store
    compares it byte for byte, so parsing it here would hide a spacing difference."""
    attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["All"])["Attributes"]
    out = {k: v for k, v in attrs.items() if k not in IGNORED}
    if "RedrivePolicy" in out:
        out["RedrivePolicy"] = out["RedrivePolicy"].replace(dlq_arn, "<dlq>")
    return out


def arn(sqs, url: str) -> str:
    return sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"][
        "QueueArn"
    ]


def _secret(value) -> str:
    return value.get_secret_value() if value else "test"


@pytest.fixture
def terraform(sqs_settings):
    if shutil.which("terraform") is None:
        pytest.fail("terraform is not on PATH")
    # One workspace per test: its state sits in the gitignored terraform.tfstate.d/.
    workspace = sqs_settings.queue_name
    base_env = {
        **os.environ,
        "TF_IN_AUTOMATION": "1",
        "AWS_ACCESS_KEY_ID": _secret(sqs_settings.aws_access_key_id),
        "AWS_SECRET_ACCESS_KEY": _secret(sqs_settings.aws_secret_access_key),
        "TF_VAR_aws_endpoint_url": sqs_settings.aws_endpoint_url or "",
        "TF_VAR_aws_region": sqs_settings.aws_default_region,
        "TF_VAR_queue_name": sqs_settings.queue_name,
        "TF_VAR_dlq_name": sqs_settings.dlq_name,
        "TF_VAR_max_receive_count": str(sqs_settings.max_receive_count),
    }
    base_env.pop("TF_WORKSPACE", None)

    def tf(args, env, check=True) -> subprocess.CompletedProcess:
        result = subprocess.run(
            ["terraform", f"-chdir={TF_DIR}", *args], env=env, capture_output=True, text=True
        )
        if check and result.returncode != 0:
            pytest.fail(f"terraform {args[0]} failed:\n{result.stdout}\n{result.stderr}")
        return result

    tf(["workspace", "new", workspace], base_env)
    ws_env = {**base_env, "TF_WORKSPACE": workspace}

    def run(*args: str, check: bool = True) -> subprocess.CompletedProcess:
        return tf([*args, "-input=false"], ws_env, check)

    yield run
    tf(["destroy", "-auto-approve", "-input=false"], ws_env, check=False)
    tf(["workspace", "select", "default"], base_env, check=False)
    tf(["workspace", "delete", workspace], base_env, check=False)


def test_terraform_queues_match_ensure_queues_and_the_app_accepts_them(
    terraform, sqs, sqs_settings
):
    """One apply per test run: each apply and destroy waits about a minute on LocalStack."""
    terraform("apply", "-auto-approve")
    tf_main = sqs.get_queue_url(QueueName=sqs_settings.queue_name)["QueueUrl"]
    tf_dlq = sqs.get_queue_url(QueueName=sqs_settings.dlq_name)["QueueUrl"]

    suffix = uuid.uuid4().hex[:8]
    py_settings = sqs_settings.model_copy(
        update={"queue_name": f"py-{suffix}", "dlq_name": f"py-{suffix}-dlq"}
    )
    py_main = ensure_queues(sqs, py_settings)
    py_dlq = sqs.get_queue_url(QueueName=py_settings.dlq_name)["QueueUrl"]
    try:
        tf_arn, py_arn = arn(sqs, tf_dlq), arn(sqs, py_dlq)
        assert comparable(sqs, tf_main, tf_arn) == comparable(sqs, py_main, py_arn)
        assert comparable(sqs, tf_dlq, tf_arn) == comparable(sqs, py_dlq, py_arn)
    finally:
        sqs.delete_queue(QueueUrl=py_main)
        sqs.delete_queue(QueueUrl=py_dlq)

    # The relay and worker call ensure_queues at start, on queues Terraform already made.
    assert ensure_queues(sqs, sqs_settings) == tf_main
    plan = terraform("plan", "-detailed-exitcode", check=False)
    assert plan.returncode == 0, plan.stdout + plan.stderr


def test_endpoint_guard_refuses_real_aws(terraform):
    result = terraform(
        "plan", "-var", "aws_endpoint_url=https://sqs.us-east-1.amazonaws.com", check=False
    )
    assert result.returncode != 0
    assert "must point at LocalStack" in result.stderr + result.stdout
