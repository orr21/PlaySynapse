output "bronze_bucket_name" {
  description = "Bronze layer S3 bucket name."
  value       = aws_s3_bucket.bronze.bucket
}

output "silver_bucket_name" {
  description = "Silver layer S3 bucket name."
  value       = aws_s3_bucket.silver.bucket
}

output "gold_bucket_name" {
  description = "Gold layer S3 bucket name."
  value       = aws_s3_bucket.gold.bucket
}

output "kinesis_raw_stream_name" {
  description = "Raw play-by-play Kinesis Data Stream name."
  value       = aws_kinesis_stream.raw_events.name
}

output "kinesis_raw_stream_arn" {
  description = "Raw play-by-play Kinesis Data Stream ARN."
  value       = aws_kinesis_stream.raw_events.arn
}

output "kinesis_gold_stream_name" {
  description = "Enriched gold Kinesis Data Stream name."
  value       = aws_kinesis_stream.gold_events.name
}

output "kinesis_gold_stream_arn" {
  description = "Enriched gold Kinesis Data Stream ARN."
  value       = aws_kinesis_stream.gold_events.arn
}

output "delta_lock_table_name" {
  description = "DynamoDB table used by delta-rs for S3 concurrency locking."
  value       = aws_dynamodb_table.delta_locks.name
}

output "iam_role_arns" {
  description = "IAM role ARNs for PlaySynapse workloads."
  value = {
    stream_processor = aws_iam_role.stream_processor.arn
    nba_live_app     = aws_iam_role.nba_live_app.arn
    nba_dashboard    = aws_iam_role.nba_dashboard.arn
  }
}
