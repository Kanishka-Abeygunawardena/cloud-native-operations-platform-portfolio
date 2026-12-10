locals {
  queue_alarm_specs = {
    backlog-age = {
      metric      = "ApproximateAgeOfOldestMessage"
      comparison  = "GreaterThanThreshold"
      threshold   = 60
      periods     = 3
      datapoints  = 2
      dead_letter = false
    }
    backlog-depth = {
      metric      = "ApproximateNumberOfMessagesVisible"
      comparison  = "GreaterThanOrEqualToThreshold"
      threshold   = 100
      periods     = 3
      datapoints  = 2
      dead_letter = false
    }
    dead-letter = {
      metric      = "ApproximateNumberOfMessagesVisible"
      comparison  = "GreaterThanOrEqualToThreshold"
      threshold   = 1
      periods     = 1
      datapoints  = 1
      dead_letter = true
    }
  }
}

resource "aws_cloudwatch_metric_alarm" "queue" {
  for_each = var.enable_managed_sqs && var.enable_cloudwatch_alarms ? local.queue_alarm_specs : {}

  alarm_name          = "${local.name}-${each.key}"
  alarm_description   = "Temporary SQS demo: ${each.key}. Missing metrics do not establish health. Review queue and worker evidence."
  namespace           = "AWS/SQS"
  metric_name         = each.value.metric
  statistic           = "Maximum"
  period              = 60
  comparison_operator = each.value.comparison
  threshold           = each.value.threshold
  evaluation_periods  = each.value.periods
  datapoints_to_alarm = each.value.datapoints
  treat_missing_data  = "notBreaching"

  dimensions = {
    QueueName = each.value.dead_letter ? aws_sqs_queue.dead_letter[0].name : aws_sqs_queue.source[0].name
  }

  actions_enabled           = false
  alarm_actions             = []
  ok_actions                = []
  insufficient_data_actions = []
}
