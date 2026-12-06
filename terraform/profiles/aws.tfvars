is_localstack       = false
environment         = "prod"
aws_region          = "us-east-1"
bucket_prefix       = "playsynapse"
kinesis_shard_count = 1
enable_mwaa         = true
enable_ecs          = true
bedrock_model_id    = "meta.llama3-8b-instruct-v1:0"

# Run the stream processor as a Kinesis-triggered Lambda instead of the ECS service.
# Build the zip first with scripts/build_lambda.sh (see README):
# enable_lambda = true

# Set these to your target AWS VPC and two private subnets before applying:
# vpc_id             = "vpc-0123456789abcdef0"
# private_subnet_ids = ["subnet-0123456789abcdef0", "subnet-0fedcba9876543210"]

# ECS Fargate networking (required when enable_ecs = true):
# ecs_subnet_ids       = ["subnet-0123456789abcdef0"]
# ecs_assign_public_ip = false                    # true only for public subnets without NAT
# ecs_ingress_cidrs    = ["203.0.113.0/24"]       # who may reach ports 7860 / 8501
