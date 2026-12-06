is_localstack       = false
environment         = "prod"
aws_region          = "us-east-1"
bucket_prefix       = "playsynapse"
kinesis_shard_count = 1
enable_mwaa         = true
enable_ecs          = true
bedrock_model_id    = "meta.llama3-8b-instruct-v1:0"

# Set these to your target AWS VPC and two private subnets before applying:
# vpc_id             = "vpc-0123456789abcdef0"
# private_subnet_ids = ["subnet-0123456789abcdef0", "subnet-0fedcba9876543210"]
