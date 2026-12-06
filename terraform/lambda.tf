# Stream processor as a Kinesis-triggered Lambda (alternative to the ECS Fargate worker).
# Build the package first: scripts/build_lambda.sh  ->  dist/stream_processor_lambda.zip
# The ECS stream_processor service is not created when enable_lambda = true (see ecs.tf).

resource "aws_cloudwatch_log_group" "stream_processor_lambda" {
  count             = var.enable_lambda ? 1 : 0
  name              = "/aws/lambda/${var.bucket_prefix}-stream-processor-${var.environment}"
  retention_in_days = 14
}

# Kinesis read + CloudWatch Logs for the shared stream processor role.
resource "aws_iam_role_policy_attachment" "stream_processor_lambda_kinesis" {
  count      = var.enable_lambda ? 1 : 0
  role       = aws_iam_role.stream_processor.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaKinesisExecutionRole"
}

resource "aws_lambda_function" "stream_processor" {
  count         = var.enable_lambda ? 1 : 0
  function_name = "${var.bucket_prefix}-stream-processor-${var.environment}"
  role          = aws_iam_role.stream_processor.arn
  runtime       = "python3.12"
  architectures = ["x86_64"]
  handler       = "stream_processor.lambda_handler.handler"
  timeout       = 60
  memory_size   = 256

  filename         = var.lambda_package_path
  source_code_hash = fileexists(var.lambda_package_path) ? filebase64sha256(var.lambda_package_path) : null

  environment {
    variables = {
      S3_BRONZE_BUCKET    = aws_s3_bucket.bronze.bucket
      KINESIS_GOLD_STREAM = aws_kinesis_stream.gold_events.name
      STREAM_DLQ_URL      = aws_sqs_queue.stream_dlq.url
    }
  }

  depends_on = [
    aws_cloudwatch_log_group.stream_processor_lambda,
    aws_iam_role_policy_attachment.stream_processor_lambda_kinesis,
    aws_iam_role_policy.stream_processor,
  ]

  lifecycle {
    precondition {
      condition     = fileexists(var.lambda_package_path)
      error_message = "enable_lambda requires the package at lambda_package_path; run scripts/build_lambda.sh first."
    }
    precondition {
      condition     = !var.is_localstack
      error_message = "enable_lambda is only supported on real AWS (is_localstack = false)."
    }
  }
}

resource "aws_lambda_event_source_mapping" "stream_processor" {
  count             = var.enable_lambda ? 1 : 0
  event_source_arn  = aws_kinesis_stream.raw_events.arn
  function_name     = aws_lambda_function.stream_processor[0].arn
  starting_position = "LATEST"

  batch_size                         = 100
  maximum_batching_window_in_seconds = 1
  function_response_types            = ["ReportBatchItemFailures"]
  bisect_batch_on_function_error     = true
  maximum_retry_attempts             = 3
  maximum_record_age_in_seconds      = 3600

  # Batches that keep failing after the retries are described (not copied) to the DLQ.
  # The execution role needs sqs:SendMessage on it (see WriteStreamDlq in iam.tf).
  destination_config {
    on_failure {
      destination_arn = aws_sqs_queue.stream_dlq.arn
    }
  }
}
