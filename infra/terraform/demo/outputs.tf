output "repository_url" {
  value = aws_ecr_repository.demo.repository_url
}

output "cluster_arn" {
  value = aws_ecs_cluster.demo.arn
}

output "task_network" {
  value = local.task_network
}

output "database_secret_arns" {
  description = "References for the bootstrap and release runbook. These contain no secret values."
  value       = { for role, secret in aws_secretsmanager_secret.database : role => secret.arn }
}

output "setup_task_definitions" {
  value = { for name, task in aws_ecs_task_definition.setup : name => task.arn }
}

output "app_task_definition" {
  value = one(aws_ecs_task_definition.app[*].arn)
}

output "broker_task_definition" {
  description = "Optional one-shot managed SQS task. Start and stop separately from the API smoke task."
  value       = one(aws_ecs_task_definition.broker[*].arn)
}

output "managed_sqs_queues" {
  description = "Managed source and dead-letter identities for the approved run."
  value = var.enable_managed_sqs ? {
    source      = { arn = aws_sqs_queue.source[0].arn, url = local.source_url }
    dead_letter = { arn = aws_sqs_queue.dead_letter[0].arn, url = "${local.source_url}-dlq" }
  } : null
}
