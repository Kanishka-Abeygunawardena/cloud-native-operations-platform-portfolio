# Optional AWS queue alarms

The optional CloudWatch alarms evaluate native, approximate SQS metrics from the `AWS/SQS` namespace. They complement the private Prometheus alerts and default to off. Both `enable_managed_sqs` and `enable_cloudwatch_alarms` must be true to create them. The alarms have no notification or scaling actions.

| Alarm | Queue | Metric | Threshold | Evaluation |
| --- | --- | --- | --- | --- |
| backlog-age | Source | ApproximateAgeOfOldestMessage | > 60 seconds | 2 of 3 60-second periods |
| backlog-depth | Source | ApproximateNumberOfMessagesVisible | >= 100 | 2 of 3 60-second periods |
| dead-letter | DLQ | ApproximateNumberOfMessagesVisible | >= 1 | 1 of 1 60-second period |

All use Maximum and the exact QueueName dimension. These are initial demo thresholds, not measured production SLOs. Inactive queues may emit no metrics; missing data is treated as notBreaching to avoid idle false alarms, not as proof of health. Age and depth do not cover every stalled outbox or in-flight message. Check the existing database and Prometheus evidence too. SQS metrics can be delayed, and a short bounded task may finish before meaningful alarm evaluation.

## Validation

Terraform mock plans cover alarm definitions. Live metric evaluation and teardown were outside the Sydney acceptance exercise because the alarms were disabled. During a separate live evaluation, use recent metric datapoints to distinguish an idle queue from missing data, record observed state transitions, and verify the alarm resources are removed at teardown.

[AWS SQS metrics](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-available-cloudwatch-metrics.html), [CloudWatch missing data](https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/alarms-and-missing-data.html).
