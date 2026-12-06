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

variable "enable_lambda" {
  description = "Run the stream processor as a Kinesis-triggered AWS Lambda INSTEAD of the ECS Fargate stream_processor service (real AWS only). When true, the ECS stream_processor ECR repo/task/service are not created so only one consumer runs; the other ECS services (live app, dashboard) are unaffected. Build the package first with scripts/build_lambda.sh."
  type        = bool
  default     = false
}

variable "lambda_package_path" {
  description = "Path (relative to the Terraform working directory) of the stream processor Lambda zip built by scripts/build_lambda.sh."
  type        = string
  default     = "../dist/stream_processor_lambda.zip"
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

variable "ecs_subnet_ids" {
  description = "Subnet IDs where ECS Fargate tasks run (when enable_ecs is true)."
  type        = list(string)
  default     = []
}

variable "ecs_assign_public_ip" {
  description = "Assign a public IP to ECS tasks (required in public subnets without a NAT gateway)."
  type        = bool
  default     = false
}

variable "ecs_ingress_cidrs" {
  description = "CIDR blocks allowed to reach the web UIs (ports 7860 and 8501)."
  type        = list(string)
  default     = []
}
