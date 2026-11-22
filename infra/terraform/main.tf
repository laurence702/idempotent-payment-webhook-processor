# S8: SQS queue + DLQ + redrive (+ Lambda later). Validated against LocalStack, never applied
# to real AWS (the $0 rule). No credentials or account ids in this file; use variables.
#
# TODO(you):
#  - provider "aws" with endpoints { sqs = var.aws_endpoint_url } for LocalStack, skip_* flags
#    for credentials/metadata checks. Variable values live in terraform.tfvars (gitignored);
#    ship terraform.tfvars.example with placeholders.
#  - aws_sqs_queue "dlq": message_retention_seconds long enough to investigate (decide).
#  - aws_sqs_queue "main": visibility_timeout_seconds > worst-case processing time (Lambda
#    guidance is >= 6x function timeout), redrive_policy { deadLetterTargetArn, maxReceiveCount }
#    from the same variable that .env.example uses, so the two cannot drift.
#  - aws_sqs_queue_redrive_allow_policy on the DLQ (optional hardening).
#  - Lambda + event source mapping with function_response_types = ["ReportBatchItemFailures"]:
#    written and `terraform validate`d; its concurrency ceiling is an ANALYTICAL note in the
#    README ("not measured": LocalStack does not enforce real Lambda scaling).
# Checks: `terraform fmt -check`, `terraform validate`, `terraform plan` against LocalStack.
