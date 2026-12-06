# Dead-letter queue for the stream processor: events that cannot be decoded, enriched,
# archived or published, plus Lambda on-failure records. Re-drive with scripts/redrive_dlq.py.
resource "aws_sqs_queue" "stream_dlq" {
  name                      = "${var.bucket_prefix}-stream-dlq-${var.environment}"
  message_retention_seconds = 1209600 # 14 days (SQS maximum)

  # LocalStack Community does not need/emulate SSE; AWS uses SQS-managed keys.
  sqs_managed_sse_enabled = !var.is_localstack
}
