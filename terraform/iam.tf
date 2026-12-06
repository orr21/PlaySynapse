data "aws_iam_policy_document" "ecs_tasks_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com", "lambda.amazonaws.com"]
    }
  }
}

# 1. Stream Processor (reads raw Kinesis, archives to Bronze S3, writes gold Kinesis)
resource "aws_iam_role" "stream_processor" {
  name               = "${var.bucket_prefix}-stream-processor-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

data "aws_iam_policy_document" "stream_processor" {
  statement {
    sid = "ReadRawKinesis"
    actions = [
      "kinesis:DescribeStream",
      "kinesis:DescribeStreamSummary",
      "kinesis:GetRecords",
      "kinesis:GetShardIterator",
      "kinesis:ListShards",
    ]
    resources = [aws_kinesis_stream.raw_events.arn]
  }

  statement {
    sid = "WriteGoldKinesis"
    actions = [
      "kinesis:PutRecord",
      "kinesis:PutRecords",
    ]
    resources = [aws_kinesis_stream.gold_events.arn]
  }

  statement {
    sid = "WriteStreamDlq"
    actions = [
      "sqs:SendMessage",
      "sqs:GetQueueUrl",
    ]
    resources = [aws_sqs_queue.stream_dlq.arn]
  }

  statement {
    sid = "ArchiveBronzeS3"
    actions = [
      "s3:PutObject",
    ]
    resources = ["${aws_s3_bucket.bronze.arn}/*"]
  }
}

resource "aws_iam_role_policy" "stream_processor" {
  name   = "stream-processor-policy"
  role   = aws_iam_role.stream_processor.id
  policy = data.aws_iam_policy_document.stream_processor.json
}

# 2. NBA Live App (reads gold Kinesis, invokes Amazon Bedrock)
resource "aws_iam_role" "nba_live_app" {
  name               = "${var.bucket_prefix}-nba-live-app-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

data "aws_iam_policy_document" "nba_live_app" {
  statement {
    sid = "ReadGoldKinesis"
    actions = [
      "kinesis:DescribeStream",
      "kinesis:DescribeStreamSummary",
      "kinesis:GetRecords",
      "kinesis:GetShardIterator",
      "kinesis:ListShards",
    ]
    resources = [aws_kinesis_stream.gold_events.arn]
  }

  statement {
    sid     = "InvokeBedrock"
    actions = ["bedrock:InvokeModel"]
    resources = [
      "arn:aws:bedrock:${var.aws_region}::foundation-model/${var.bedrock_model_id}",
    ]
  }
}

resource "aws_iam_role_policy" "nba_live_app" {
  name   = "nba-live-app-policy"
  role   = aws_iam_role.nba_live_app.id
  policy = data.aws_iam_policy_document.nba_live_app.json
}

# 3. NBA Dashboard (reads Gold S3 Delta Lake)
resource "aws_iam_role" "nba_dashboard" {
  name               = "${var.bucket_prefix}-nba-dashboard-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

data "aws_iam_policy_document" "nba_dashboard" {
  statement {
    sid = "ListGoldBucket"
    actions = [
      "s3:ListBucket",
      "s3:GetBucketLocation",
    ]
    resources = [aws_s3_bucket.gold.arn]
  }

  statement {
    sid       = "ReadGoldObjects"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.gold.arn}/*"]
  }
}

resource "aws_iam_role_policy" "nba_dashboard" {
  name   = "nba-dashboard-policy"
  role   = aws_iam_role.nba_dashboard.id
  policy = data.aws_iam_policy_document.nba_dashboard.json
}
