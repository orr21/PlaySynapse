locals {
  ecs_services = toset(["stream_processor", "nba_live_app", "nba_dashboard"])
}

resource "aws_ecr_repository" "services" {
  for_each             = var.enable_ecs ? local.ecs_services : toset([])
  name                 = "${var.bucket_prefix}/${each.key}"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_ecs_cluster" "main" {
  count = var.enable_ecs ? 1 : 0
  name  = "${var.bucket_prefix}-cluster-${var.environment}"
}

resource "aws_cloudwatch_log_group" "ecs" {
  for_each          = var.enable_ecs ? local.ecs_services : toset([])
  name              = "/ecs/${var.bucket_prefix}-${var.environment}/${each.key}"
  retention_in_days = 14
}

resource "aws_iam_role" "ecs_execution" {
  count = var.enable_ecs ? 1 : 0
  name  = "${var.bucket_prefix}-ecs-exec-${var.environment}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "ecs_execution" {
  count      = var.enable_ecs ? 1 : 0
  role       = aws_iam_role.ecs_execution[0].name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_ecs_task_definition" "stream_processor" {
  count                    = var.enable_ecs ? 1 : 0
  family                   = "${var.bucket_prefix}-stream-processor-${var.environment}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "256"
  memory                   = "512"
  execution_role_arn       = aws_iam_role.ecs_execution[0].arn
  task_role_arn            = aws_iam_role.stream_processor.arn

  container_definitions = jsonencode([{
    name      = "stream_processor"
    image     = "${aws_ecr_repository.services["stream_processor"].repository_url}:latest"
    essential = true
    environment = [
      { name = "AWS_REGION", value = var.aws_region },
      { name = "S3_BRONZE_BUCKET", value = aws_s3_bucket.bronze.bucket },
      { name = "KINESIS_RAW_STREAM", value = aws_kinesis_stream.raw_events.name },
      { name = "KINESIS_GOLD_STREAM", value = aws_kinesis_stream.gold_events.name },
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.ecs["stream_processor"].name
        "awslogs-region"        = var.aws_region
        "awslogs-stream-prefix" = "ecs"
      }
    }
  }])
}

resource "aws_ecs_task_definition" "nba_live_app" {
  count                    = var.enable_ecs ? 1 : 0
  family                   = "${var.bucket_prefix}-nba-live-app-${var.environment}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "512"
  memory                   = "1024"
  execution_role_arn       = aws_iam_role.ecs_execution[0].arn
  task_role_arn            = aws_iam_role.nba_live_app.arn

  container_definitions = jsonencode([{
    name      = "nba_live_app"
    image     = "${aws_ecr_repository.services["nba_live_app"].repository_url}:latest"
    essential = true
    portMappings = [{
      containerPort = 7860
      hostPort      = 7860
      protocol      = "tcp"
    }]
    environment = [
      { name = "AWS_REGION", value = var.aws_region },
      { name = "KINESIS_GOLD_STREAM", value = aws_kinesis_stream.gold_events.name },
      { name = "LLM_PROVIDER", value = "bedrock" },
      { name = "BEDROCK_MODEL_ID", value = var.bedrock_model_id },
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.ecs["nba_live_app"].name
        "awslogs-region"        = var.aws_region
        "awslogs-stream-prefix" = "ecs"
      }
    }
  }])
}

resource "aws_ecs_task_definition" "nba_dashboard" {
  count                    = var.enable_ecs ? 1 : 0
  family                   = "${var.bucket_prefix}-nba-dashboard-${var.environment}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "512"
  memory                   = "1024"
  execution_role_arn       = aws_iam_role.ecs_execution[0].arn
  task_role_arn            = aws_iam_role.nba_dashboard.arn

  container_definitions = jsonencode([{
    name      = "nba_dashboard"
    image     = "${aws_ecr_repository.services["nba_dashboard"].repository_url}:latest"
    essential = true
    portMappings = [{
      containerPort = 8501
      hostPort      = 8501
      protocol      = "tcp"
    }]
    environment = [
      { name = "AWS_REGION", value = var.aws_region },
      { name = "S3_GOLD_BUCKET", value = aws_s3_bucket.gold.bucket },
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.ecs["nba_dashboard"].name
        "awslogs-region"        = var.aws_region
        "awslogs-stream-prefix" = "ecs"
      }
    }
  }])
}
