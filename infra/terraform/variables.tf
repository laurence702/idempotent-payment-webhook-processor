variable "aws_region" {
  type    = string
  default = "us-east-1"
}

# Required and local-only: this module is validated against LocalStack and never applied to
# real AWS. Lifting that is a deliberate change to this block, not a variable value.
variable "aws_endpoint_url" {
  type = string

  validation {
    condition     = can(regex("^https?://(localhost|127\\.0\\.0\\.1|localstack)(:[0-9]+)?/?$", var.aws_endpoint_url))
    error_message = "aws_endpoint_url must point at LocalStack on this machine."
  }
}

variable "queue_name" {
  type = string
}

variable "dlq_name" {
  type = string
}

variable "max_receive_count" {
  type    = number
  default = 5

  validation {
    condition     = var.max_receive_count >= 1 && var.max_receive_count <= 1000
    error_message = "max_receive_count must be between 1 and 1000, as SQS allows."
  }
}
