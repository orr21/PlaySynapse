locals {
  mwaa_env_name = "${var.bucket_prefix}-airflow-${var.environment}"
}

data "aws_caller_identity" "current" {
  count = var.enable_mwaa ? 1 : 0
}

resource "aws_s3_bucket" "mwaa_dags" {
  count         = var.enable_mwaa ? 1 : 0
  bucket        = "${var.bucket_prefix}-mwaa-dags-${var.environment}"
  force_destroy = false
}

# MWAA requires the source bucket to be versioned and to block all public access.
resource "aws_s3_bucket_versioning" "mwaa_dags" {
  count  = var.enable_mwaa ? 1 : 0
  bucket = aws_s3_bucket.mwaa_dags[0].id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_public_access_block" "mwaa_dags" {
  count                   = var.enable_mwaa ? 1 : 0
  bucket                  = aws_s3_bucket.mwaa_dags[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Pinned Python dependencies for the Airflow workers.
resource "aws_s3_object" "mwaa_requirements" {
  count  = var.enable_mwaa ? 1 : 0
  bucket = aws_s3_bucket.mwaa_dags[0].id
  key    = "requirements.txt"
  source = "${path.module}/../airflow/requirements.txt"
  etag   = filemd5("${path.module}/../airflow/requirements.txt")

  depends_on = [aws_s3_bucket_versioning.mwaa_dags]
}

# Startup script: MWAA does not let us set arbitrary environment variables, so the
# lakehouse config consumed by playsynapse/aws.py is exported here.
#
# NOTE: MWAA puts the `dags/` folder on sys.path. The CD pipeline must therefore sync
# the shared `playsynapse/` package into `dags/playsynapse/` next to the DAG files
# (e.g. `aws s3 sync playsynapse/ s3://<mwaa-dags-bucket>/dags/playsynapse/`).
resource "aws_s3_object" "mwaa_startup" {
  count  = var.enable_mwaa ? 1 : 0
  bucket = aws_s3_bucket.mwaa_dags[0].id
  key    = "startup.sh"
  content = templatefile("${path.module}/templates/mwaa_startup.sh.tftpl", {
    aws_region       = var.aws_region
    bronze_bucket    = aws_s3_bucket.bronze.bucket
    silver_bucket    = aws_s3_bucket.silver.bucket
    gold_bucket      = aws_s3_bucket.gold.bucket
    delta_lock_table = aws_dynamodb_table.delta_locks.name
  })

  depends_on = [aws_s3_bucket_versioning.mwaa_dags]
}

data "aws_iam_policy_document" "mwaa_assume" {
  count = var.enable_mwaa ? 1 : 0
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["airflow-env.amazonaws.com", "airflow.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "mwaa_execution" {
  count              = var.enable_mwaa ? 1 : 0
  name               = "${var.bucket_prefix}-mwaa-exec-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.mwaa_assume[0].json
}

data "aws_iam_policy_document" "mwaa_execution" {
  count = var.enable_mwaa ? 1 : 0
  statement {
    sid = "LakehouseAndDagsS3"
    actions = [
      "s3:GetObject*",
      "s3:GetBucket*",
      "s3:List*",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
    ]
    resources = [
      aws_s3_bucket.mwaa_dags[0].arn,
      "${aws_s3_bucket.mwaa_dags[0].arn}/*",
      aws_s3_bucket.bronze.arn,
      "${aws_s3_bucket.bronze.arn}/*",
      aws_s3_bucket.silver.arn,
      "${aws_s3_bucket.silver.arn}/*",
      aws_s3_bucket.gold.arn,
      "${aws_s3_bucket.gold.arn}/*",
    ]
  }

  statement {
    sid       = "MwaaAccountPublicAccessBlock"
    actions   = ["s3:GetAccountPublicAccessBlock"]
    resources = ["*"]
  }

  statement {
    sid       = "MwaaPublishMetrics"
    actions   = ["airflow:PublishMetrics"]
    resources = ["arn:aws:airflow:${var.aws_region}:${data.aws_caller_identity.current[0].account_id}:environment/${local.mwaa_env_name}"]
  }

  statement {
    sid = "DeltaLockTable"
    actions = [
      "dynamodb:GetItem",
      "dynamodb:PutItem",
      "dynamodb:UpdateItem",
      "dynamodb:DeleteItem",
      "dynamodb:Query",
      "dynamodb:Scan",
    ]
    resources = [aws_dynamodb_table.delta_locks.arn]
  }

  statement {
    sid = "MwaaLogs"
    actions = [
      "logs:CreateLogStream",
      "logs:CreateLogGroup",
      "logs:PutLogEvents",
      "logs:GetLogEvents",
      "logs:GetLogRecord",
      "logs:GetLogGroupFields",
      "logs:GetQueryResults",
    ]
    resources = ["arn:aws:logs:${var.aws_region}:${data.aws_caller_identity.current[0].account_id}:log-group:airflow-${local.mwaa_env_name}-*"]
  }

  statement {
    sid       = "MwaaLogGroupsDescribe"
    actions   = ["logs:DescribeLogGroups"]
    resources = ["*"]
  }

  statement {
    sid       = "MwaaCloudWatchMetrics"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]
  }

  statement {
    sid = "MwaaCeleryQueue"
    actions = [
      "sqs:ChangeMessageVisibility",
      "sqs:DeleteMessage",
      "sqs:GetQueueAttributes",
      "sqs:GetQueueUrl",
      "sqs:ReceiveMessage",
      "sqs:SendMessage",
    ]
    resources = ["arn:aws:sqs:${var.aws_region}:*:airflow-celery-*"]
  }

  statement {
    sid = "MwaaSqsEncryption"
    actions = [
      "kms:Decrypt",
      "kms:DescribeKey",
      "kms:GenerateDataKey*",
      "kms:Encrypt",
    ]
    not_resources = ["arn:aws:kms:*:${data.aws_caller_identity.current[0].account_id}:key/*"]
    condition {
      test     = "StringLike"
      variable = "kms:ViaService"
      values   = ["sqs.${var.aws_region}.amazonaws.com"]
    }
  }
}

resource "aws_iam_role_policy" "mwaa_execution" {
  count  = var.enable_mwaa ? 1 : 0
  name   = "mwaa-execution-policy"
  role   = aws_iam_role.mwaa_execution[0].id
  policy = data.aws_iam_policy_document.mwaa_execution[0].json
}

resource "aws_security_group" "mwaa" {
  count       = var.enable_mwaa ? 1 : 0
  name        = "${var.bucket_prefix}-mwaa-sg-${var.environment}"
  description = "Security group for PlaySynapse MWAA environment"
  vpc_id      = var.vpc_id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_mwaa_environment" "main" {
  count              = var.enable_mwaa ? 1 : 0
  name               = local.mwaa_env_name
  airflow_version    = "2.10.3"
  environment_class  = "mw1.small"
  execution_role_arn = aws_iam_role.mwaa_execution[0].arn
  source_bucket_arn  = aws_s3_bucket.mwaa_dags[0].arn
  dag_s3_path        = "dags/"

  requirements_s3_path             = aws_s3_object.mwaa_requirements[0].key
  requirements_s3_object_version   = aws_s3_object.mwaa_requirements[0].version_id
  startup_script_s3_path           = aws_s3_object.mwaa_startup[0].key
  startup_script_s3_object_version = aws_s3_object.mwaa_startup[0].version_id

  network_configuration {
    security_group_ids = [aws_security_group.mwaa[0].id]
    subnet_ids         = var.private_subnet_ids
  }

  webserver_access_mode = "PUBLIC_ONLY"

  airflow_configuration_options = {
    "core.load_examples" = "False"
  }

  depends_on = [aws_s3_bucket_public_access_block.mwaa_dags]

  lifecycle {
    precondition {
      condition     = length(var.private_subnet_ids) == 2
      error_message = "enable_mwaa requires exactly two private_subnet_ids in different availability zones."
    }
    precondition {
      condition     = var.vpc_id != ""
      error_message = "enable_mwaa requires vpc_id to be set."
    }
  }
}
