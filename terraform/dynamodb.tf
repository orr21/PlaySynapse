# DynamoDB lock table compatible with delta-rs S3 multi-writer locking on real AWS.
resource "aws_dynamodb_table" "delta_locks" {
  name         = "${var.bucket_prefix}-delta-locks-${var.environment}"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "tablePath"
  range_key    = "fileName"

  attribute {
    name = "tablePath"
    type = "S"
  }

  attribute {
    name = "fileName"
    type = "S"
  }
}
