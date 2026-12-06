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

output "stream_dlq_url" {
  description = "Stream processor dead-letter SQS queue URL (set as STREAM_DLQ_URL)."
  value       = aws_sqs_queue.stream_dlq.url
}

output "stream_dlq_arn" {
  description = "Stream processor dead-letter SQS queue ARN."
  value       = aws_sqs_queue.stream_dlq.arn
}

output "stream_dlq_name" {
  description = "Stream processor dead-letter SQS queue name (set as STREAM_DLQ_NAME)."
  value       = aws_sqs_queue.stream_dlq.name
}

output "stream_processor_lambda_name" {
  description = "Stream processor Lambda function name (null when enable_lambda = false)."
  value       = try(aws_lambda_function.stream_processor[0].function_name, null)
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

output "ecs_cluster_name" {
  description = "ECS cluster name (null when enable_ecs = false)."
  value       = try(aws_ecs_cluster.main[0].name, null)
}

output "ecr_repository_urls" {
  description = "ECR repository URLs per service (empty when enable_ecs = false)."
  value       = { for k, repo in aws_ecr_repository.services : k => repo.repository_url }
}

output "ecs_service_names" {
  description = "ECS service names per workload (empty when enable_ecs = false)."
  value       = { for k, svc in aws_ecs_service.services : k => svc.name }
}

output "mwaa_dags_bucket_name" {
  description = "MWAA source bucket for DAGs (null when enable_mwaa = false)."
  value       = try(aws_s3_bucket.mwaa_dags[0].bucket, null)
}
