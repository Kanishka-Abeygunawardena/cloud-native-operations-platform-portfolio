locals {
  role_secrets = merge({
    bootstrap = concat(
      [aws_db_instance.demo.master_user_secret[0].secret_arn],
      [for secret in aws_secretsmanager_secret.database : secret.arn]
    )
    migrate = [aws_secretsmanager_secret.database["migrate"].arn]
    app = concat(
      [aws_secretsmanager_secret.database["api"].arn],
      var.enable_managed_sqs ? [] : [aws_secretsmanager_secret.database["worker"].arn]
    )
    }, var.enable_managed_sqs ? {
    broker = [aws_secretsmanager_secret.database["relay"].arn, aws_secretsmanager_secret.database["consume"].arn]
  } : {})
  ecs_trust = {
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Condition = {
        StringEquals = { "aws:SourceAccount" = var.account_id }
        ArnLike      = { "aws:SourceArn" = "arn:aws:ecs:${var.region}:${var.account_id}:*" }
      }
    }]
  }
}

resource "aws_iam_role" "execution" {
  for_each = local.role_secrets

  name               = "${local.name}-${each.key}-exec"
  assume_role_policy = jsonencode(local.ecs_trust)
}

resource "aws_iam_role_policy" "execution" {
  for_each = local.role_secrets

  name = "pull-log-and-inject"
  role = aws_iam_role.execution[each.key].name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action   = ["ecr:GetAuthorizationToken"]
        Effect   = "Allow"
        Resource = "*"
      },
      {
        Action   = ["ecr:BatchCheckLayerAvailability", "ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"]
        Effect   = "Allow"
        Resource = aws_ecr_repository.demo.arn
      },
      {
        Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
        Effect   = "Allow"
        Resource = "${trimsuffix(aws_cloudwatch_log_group.demo.arn, ":*")}:log-stream:*"
      },
      {
        Action   = ["secretsmanager:GetSecretValue"]
        Effect   = "Allow"
        Resource = each.value
      }
    ]
  })
}
