provider "aws" {
  region                      = var.aws_region
  s3_use_path_style           = var.is_localstack
  skip_credentials_validation = var.is_localstack
  skip_metadata_api_check     = var.is_localstack
  skip_requesting_account_id  = var.is_localstack

  access_key = var.is_localstack ? "test" : null
  secret_key = var.is_localstack ? "test" : null

  endpoints {
    s3       = var.is_localstack ? var.localstack_endpoint : null
    kinesis  = var.is_localstack ? var.localstack_endpoint : null
    dynamodb = var.is_localstack ? var.localstack_endpoint : null
    iam      = var.is_localstack ? var.localstack_endpoint : null
    sts      = var.is_localstack ? var.localstack_endpoint : null
    sqs      = var.is_localstack ? var.localstack_endpoint : null
  }

  default_tags {
    tags = {
      Project     = "PlaySynapse"
      Environment = var.environment
      ManagedBy   = "Terraform"
    }
  }
}
