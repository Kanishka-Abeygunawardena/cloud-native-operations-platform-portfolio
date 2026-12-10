resource "aws_cloudwatch_log_group" "demo" {
  name              = "/ecs/${local.name}"
  retention_in_days = 3
}
