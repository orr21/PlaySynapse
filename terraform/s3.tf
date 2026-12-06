resource "aws_s3_bucket" "bronze" {
  bucket        = "${var.bucket_prefix}-bronze-${var.environment}"
  force_destroy = var.is_localstack
}

resource "aws_s3_bucket" "silver" {
  bucket        = "${var.bucket_prefix}-silver-${var.environment}"
  force_destroy = var.is_localstack
}

resource "aws_s3_bucket" "gold" {
  bucket        = "${var.bucket_prefix}-gold-${var.environment}"
  force_destroy = var.is_localstack
}
