locals {
  # With enable_lambda the stream processor runs as a Lambda, so it gets no ECR repo,
  # log group, task definition or service (avoids two consumers on the raw stream).
  ecs_services = var.enable_lambda ? toset(["nba_live_app", "nba_dashboard"]) : toset(["stream_processor", "nba_live_app", "nba_dashboard"])
}

resource "aws_ecr_repository" "services" {
  for_each             = var.enable_ecs ? local.ecs_services : toset([])
  name                 = "${var.bucket_prefix}/${each.key}"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_ecr_lifecycle_policy" "services" {
  for_each   = aws_ecr_repository.services
  repository = each.value.name

  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep the last 10 images"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = 10
      }
      action = { type = "expire" }
    }]
  })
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
  count                    = var.enable_ecs && !var.enable_lambda ? 1 : 0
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
      { name = "STREAM_DLQ_URL", value = aws_sqs_queue.stream_dlq.url },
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

# ---------------------------------------------------------------------------
# Services (without these the task definitions above would never run)
# ---------------------------------------------------------------------------

locals {
  ecs_task_definition_arns = var.enable_ecs ? merge(
    var.enable_lambda ? {} : { stream_processor = aws_ecs_task_definition.stream_processor[0].arn },
    {
      nba_live_app  = aws_ecs_task_definition.nba_live_app[0].arn
      nba_dashboard = aws_ecs_task_definition.nba_dashboard[0].arn
    }
  ) : {}

  # Inbound web ports per service; the stream processor is a headless worker.
  ecs_ingress_ports = [7860, 8501]
  ecs_ingress_rules = var.enable_ecs ? {
    for pair in setproduct(var.ecs_ingress_cidrs, local.ecs_ingress_ports) :
    "${pair[0]}-${pair[1]}" => { cidr = pair[0], port = pair[1] }
  } : {}
}

resource "aws_security_group" "ecs" {
  count       = var.enable_ecs ? 1 : 0
  name        = "${var.bucket_prefix}-ecs-sg-${var.environment}"
  description = "Security group for PlaySynapse ECS Fargate services"
  vpc_id      = var.vpc_id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_vpc_security_group_ingress_rule" "ecs" {
  for_each          = local.ecs_ingress_rules
  security_group_id = aws_security_group.ecs[0].id
  cidr_ipv4         = each.value.cidr
  from_port         = each.value.port
  to_port           = each.value.port
  ip_protocol       = "tcp"
  description       = "PlaySynapse web UI port ${each.value.port}"
}

resource "aws_ecs_service" "services" {
  for_each        = local.ecs_task_definition_arns
  name            = "${var.bucket_prefix}-${replace(each.key, "_", "-")}-${var.environment}"
  cluster         = aws_ecs_cluster.main[0].id
  task_definition = each.value
  desired_count   = 1
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = var.ecs_subnet_ids
    security_groups  = [aws_security_group.ecs[0].id]
    assign_public_ip = var.ecs_assign_public_ip
  }

  lifecycle {
    ignore_changes = [desired_count]

    precondition {
      condition     = length(var.ecs_subnet_ids) > 0
      error_message = "enable_ecs requires at least one subnet in ecs_subnet_ids."
    }
    precondition {
      condition     = var.vpc_id != ""
      error_message = "enable_ecs requires vpc_id to be set."
    }
  }
}
