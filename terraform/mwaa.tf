resource "aws_s3_bucket" "mwaa_dags" {
  count         = var.enable_mwaa ? 1 : 0
  bucket        = "${var.bucket_prefix}-mwaa-dags-${var.environment}"
  force_destroy = false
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
    actions = ["s3:*"]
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
    actions   = ["logs:CreateLogStream", "logs:CreateLogGroup", "logs:PutLogEvents", "logs:GetLogEvents"]
    resources = ["*"]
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
  name               = "${var.bucket_prefix}-airflow-${var.environment}"
  airflow_version    = "2.10.3"
  environment_class  = "mw1.small"
  execution_role_arn = aws_iam_role.mwaa_execution[0].arn
  source_bucket_arn  = aws_s3_bucket.mwaa_dags[0].arn
  dag_s3_path        = "dags/"

  network_configuration {
    security_group_ids = [aws_security_group.mwaa[0].id]
    subnet_ids         = var.private_subnet_ids
  }

  webserver_access_mode = "PUBLIC_ONLY"

  airflow_configuration_options = {
    "core.load_examples" = "False"
  }
}
