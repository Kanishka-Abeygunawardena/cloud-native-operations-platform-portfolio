resource "aws_ecr_repository" "demo" {
  name                 = local.name
  image_tag_mutability = "IMMUTABLE"
  force_delete         = false

  encryption_configuration {
    encryption_type = "AES256"
  }

  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_ecs_cluster" "demo" {
  name = local.name

  setting {
    name  = "containerInsights"
    value = "disabled"
  }
}

locals {
  task_network = {
    awsvpcConfiguration = {
      subnets        = [aws_subnet.tasks.id]
      securityGroups = [aws_security_group.tasks.id]
      assignPublicIp = "ENABLED"
    }
  }
  container = {
    image                  = "${aws_ecr_repository.demo.repository_url}@${coalesce(var.image_digest, "unregistered")}"
    user                   = "10001:10001"
    readonlyRootFilesystem = true
    linuxParameters = {
      initProcessEnabled = true
      capabilities       = { add = [], drop = ["ALL"] }
    }
    mountPoints    = []
    portMappings   = []
    systemControls = []
    volumesFrom    = []
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.demo.name
        awslogs-stream-prefix = "demo"
        awslogs-region        = var.region
        mode                  = "non-blocking"
        max-buffer-size       = "1m"
      }
    }
  }
  db_environment = [
    { name = "DEMO_DB_HOST", value = aws_db_instance.demo.address },
    { name = "DEMO_DB_NAME", value = local.database_name },
    { name = "DEMO_DB_REGION", value = var.region },
    { name = "DEMO_SCHEMA_HEAD", value = local.schema_head },
    { name = "DEMO_SQS_ENABLED", value = tostring(var.enable_managed_sqs) },
  ]
  sqs_environment = [
    { name = "JOB_QUEUE_TRANSPORT", value = "sqs-aws" },
    { name = "SQS_AWS_REGION", value = var.region },
    { name = "SQS_AWS_ACCOUNT_ID", value = var.account_id },
    { name = "SQS_AWS_RUN_ID", value = var.run_id },
    { name = "SQS_AWS_SOURCE_URL", value = local.source_url },
    { name = "SQS_AWS_DLQ_URL", value = "${local.source_url}-dlq" },
  ]
  password = {
    for role, secret in aws_secretsmanager_secret.database :
    role => { name = "DEMO_DB_PASSWORD", valueFrom = secret.arn }
  }
  bootstrap_secrets = concat(
    [{
      name      = "DEMO_DB_PASSWORD"
      valueFrom = "${aws_db_instance.demo.master_user_secret[0].secret_arn}:password::"
    }],
    [for role, secret in aws_secretsmanager_secret.database :
    { name = "DEMO_${upper(role)}_PASSWORD", valueFrom = secret.arn }]
  )
  launcher = ["python", "-m", "cloud_native_operations_platform.aws_demo"]
}

resource "aws_ecs_task_definition" "setup" {
  for_each = var.image_digest == null ? toset([]) : toset(["bootstrap", "migrate"])

  family                   = "${local.name}-${each.key}"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = "256"
  memory                   = "512"
  execution_role_arn       = aws_iam_role.execution[each.key].arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }

  container_definitions = jsonencode([merge(local.container, {
    name        = each.key
    essential   = true
    command     = concat(local.launcher, [each.key])
    stopTimeout = 15
    environment = concat(local.db_environment, [{ name = "DEMO_DB_USER", value = local.database_users[each.key] }])
    secrets     = each.key == "bootstrap" ? local.bootstrap_secrets : [local.password.migrate]
  })])

  depends_on = [aws_iam_role_policy.execution]
}

locals {
  gate = merge(local.container, {
    name         = "schema-gate"
    essential    = false
    startTimeout = 60
    stopTimeout  = 10
    command      = concat(local.launcher, ["gate"])
    environment  = concat(local.db_environment, [{ name = "DEMO_DB_USER", value = local.database_users.api }])
    secrets      = [local.password.api]
  })
  app_containers = [
    for role in(var.enable_managed_sqs ? ["api"] : ["api", "worker"]) : merge(local.container, {
      name         = role
      essential    = true
      startTimeout = 60
      stopTimeout  = role == "worker" ? 35 : 15
      command      = concat(local.launcher, [role])
      environment = concat(local.db_environment, [{ name = "DEMO_DB_USER", value = local.database_users[role] }],
      var.enable_managed_sqs ? local.sqs_environment : [])
      secrets   = [local.password[role]]
      dependsOn = [{ containerName = "schema-gate", condition = "SUCCESS" }]
      }, role == "api" ? {
      healthCheck = {
        command     = ["CMD", "python", "-m", "cloud_native_operations_platform.aws_demo", "health"]
        interval    = 5
        timeout     = 3
        retries     = 3
        startPeriod = 10
      }
    } : {})
  ]
  smoke = merge(local.container, {
    name         = "smoke"
    essential    = true
    startTimeout = 60
    stopTimeout  = 10
    command      = concat(local.launcher, ["smoke"])
    dependsOn = concat(
      [{ containerName = "api", condition = "HEALTHY" }],
      var.enable_managed_sqs ? [] : [{ containerName = "worker", condition = "START" }]
    )
  })
  broker_container_definitions = var.enable_managed_sqs ? jsonencode(concat(
    [merge(local.gate, {
      name        = "broker-schema-gate"
      command     = concat(local.launcher, ["broker-gate"])
      environment = concat(local.db_environment, local.sqs_environment, [{ name = "DEMO_DB_USER", value = local.database_users.relay }])
      secrets     = [local.password.relay]
    })],
    [for role in ["relay", "consume"] : merge(local.container, {
      name         = role
      essential    = true
      startTimeout = 60
      stopTimeout  = 35
      command      = concat(local.launcher, [role])
      environment  = concat(local.db_environment, local.sqs_environment, [{ name = "DEMO_DB_USER", value = local.database_users[role] }])
      secrets      = [local.password[role]]
      dependsOn    = [{ containerName = "broker-schema-gate", condition = "SUCCESS" }]
    })]
  )) : "[]"
  valid_migration_receipt = try(
    var.image_digest != null &&
    var.migration_receipt.image_digest == var.image_digest &&
    var.migration_receipt.exit_code == 0 &&
    var.migration_receipt.schema_revision == local.schema_head &&
    var.migration_receipt.task_definition_arn == aws_ecs_task_definition.setup["migrate"].arn &&
    can(regex("^arn:aws:ecs:${var.region}:${var.account_id}:task/${local.name}/[0-9a-f]{32}$", var.migration_receipt.task_arn)),
    false
  )
}

resource "aws_ecs_task_definition" "app" {
  count = var.migration_receipt == null ? 0 : 1

  family                   = "${local.name}-app"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = "512"
  memory                   = "1024"
  execution_role_arn       = aws_iam_role.execution["app"].arn
  container_definitions    = jsonencode(concat([local.gate], local.app_containers, [local.smoke]))

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }

  lifecycle {
    precondition {
      condition     = local.valid_migration_receipt
      error_message = "Register the app only after a successful migration for this cluster, task definition, image and schema revision."
    }
  }

  depends_on = [aws_iam_role_policy.execution]
}

resource "aws_ecs_task_definition" "broker" {
  count = var.enable_managed_sqs && var.migration_receipt != null ? 1 : 0

  family                   = "${local.name}-broker"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = "512"
  memory                   = "1024"
  execution_role_arn       = aws_iam_role.execution["broker"].arn
  task_role_arn            = aws_iam_role.broker_task[0].arn
  container_definitions    = local.broker_container_definitions

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }

  lifecycle {
    precondition {
      condition     = local.valid_migration_receipt
      error_message = "Register the broker only after a successful migration for this cluster, task definition, image and schema revision."
    }
  }

  depends_on = [aws_iam_role_policy.execution, aws_iam_role_policy.broker_task, aws_sqs_queue_policy.https_only, aws_sqs_queue_redrive_allow_policy.dead_letter]
}
