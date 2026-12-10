locals {
  queue_name = "${local.name}-jobs"
  source_url = "https://sqs.${var.region}.amazonaws.com/${var.account_id}/${local.queue_name}"
}

resource "aws_sqs_queue" "dead_letter" {
  count = var.enable_managed_sqs ? 1 : 0

  name                      = "${local.queue_name}-dlq"
  fifo_queue                = false
  sqs_managed_sse_enabled   = true
  message_retention_seconds = 1209600
}

resource "aws_sqs_queue" "source" {
  count = var.enable_managed_sqs ? 1 : 0

  name                       = local.queue_name
  fifo_queue                 = false
  sqs_managed_sse_enabled    = true
  visibility_timeout_seconds = 60
  message_retention_seconds  = 345600
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dead_letter[0].arn
    maxReceiveCount     = 8
  })
}

resource "aws_sqs_queue_redrive_allow_policy" "dead_letter" {
  count     = var.enable_managed_sqs ? 1 : 0
  queue_url = aws_sqs_queue.dead_letter[0].url
  redrive_allow_policy = jsonencode({
    redrivePermission = "byQueue"
    sourceQueueArns   = [aws_sqs_queue.source[0].arn]
  })
}

resource "aws_sqs_queue_policy" "https_only" {
  for_each = var.enable_managed_sqs ? {
    source      = aws_sqs_queue.source[0]
    dead_letter = aws_sqs_queue.dead_letter[0]
  } : {}

  queue_url = each.value.url
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Deny"
      Principal = "*"
      Action    = "sqs:*"
      Resource  = each.value.arn
      Condition = { Bool = { "aws:SecureTransport" = "false" } }
    }]
  })
}

resource "aws_iam_role" "broker_task" {
  count = var.enable_managed_sqs ? 1 : 0

  name               = "${local.name}-broker-task"
  assume_role_policy = jsonencode(local.ecs_trust)
}

resource "aws_iam_role_policy" "broker_task" {
  count = var.enable_managed_sqs ? 1 : 0

  name = "use-demo-sqs"
  role = aws_iam_role.broker_task[0].name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = [
        "sqs:SendMessage", "sqs:ReceiveMessage", "sqs:DeleteMessage",
        "sqs:ChangeMessageVisibility", "sqs:GetQueueAttributes",
      ]
      Resource = aws_sqs_queue.source[0].arn
      }, {
      Effect   = "Allow"
      Action   = ["sqs:GetQueueAttributes"]
      Resource = aws_sqs_queue.dead_letter[0].arn
    }]
  })
}
