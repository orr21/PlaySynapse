variable "environment" {
  description = "Deployment environment suffix (e.g. local, dev, prod)."
  type        = string
  default     = "local"
}

variable "aws_region" {
  description = "Target AWS region."
  type        = string
  default     = "us-east-1"
}

variable "is_localstack" {
  description = "When true, routes AWS provider calls to LocalStack and skips AWS account validation."
  type        = bool
  default     = true
}

variable "localstack_endpoint" {
  description = "LocalStack gateway URL when is_localstack = true."
  type        = string
  default     = "http://localhost:4566"
}

variable "bucket_prefix" {
  description = "Globally unique prefix for S3 Lakehouse buckets and DynamoDB lock table."
  type        = string
  default     = "playsynapse"
}

variable "kinesis_shard_count" {
  description = "Number of shards for each Kinesis Data Stream."
  type        = number
  default     = 1
}

variable "enable_mwaa" {
  description = "Provision Amazon MWAA (Airflow) environment and DAGs bucket (real AWS only)."
  type        = bool
  default     = false
}

variable "enable_ecs" {
  description = "Provision ECR repositories and ECS Fargate cluster/tasks (real AWS only)."
  type        = bool
  default     = false
}

variable "bedrock_model_id" {
  description = "Amazon Bedrock foundation model ID for live AI narration."
  type        = string
  default     = "meta.llama3-8b-instruct-v1:0"
}

variable "vpc_id" {
  description = "VPC ID for MWAA / ECS security groups when enable_mwaa or enable_ecs is true."
  type        = string
  default     = ""
}

variable "private_subnet_ids" {
  description = "Two private subnet IDs in different AZs for Amazon MWAA."
  type        = list(string)
  default     = []
}
