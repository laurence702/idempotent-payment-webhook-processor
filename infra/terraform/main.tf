# Mirrors webhook_processor.queues.ensure_queues; tests/integration/test_terraform.py applies
# both to LocalStack and fails if their attributes differ.

locals {
  # SQS keeps a message's original enqueue time when it moves to the DLQ, so a DLQ with the
  # same retention as the source would expire redriven messages early. 14 days is the maximum.
  dlq_retention_seconds = 1209600
}

resource "aws_sqs_queue" "dlq" {
  name                      = var.dlq_name
  message_retention_seconds = local.dlq_retention_seconds
}

resource "aws_sqs_queue" "main" {
  name = var.queue_name

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dlq.arn
    maxReceiveCount     = var.max_receive_count
  })
}
