mock_provider "aws" {
  override_during = plan

  mock_resource "aws_db_instance" {
    defaults = {
      address = "ops-demo-review.abcdef123456.us-east-1.rds.amazonaws.com"
      master_user_secret = [{
        secret_arn    = "arn:aws:secretsmanager:us-east-1:000000000000:secret:master-example"
        secret_status = "active"
      }]
    }
  }

  mock_resource "aws_ecr_repository" {
    defaults = {
      arn            = "arn:aws:ecr:us-east-1:000000000000:repository/ops-demo-review"
      repository_url = "000000000000.dkr.ecr.us-east-1.amazonaws.com/ops-demo-review"
    }
  }

  mock_resource "aws_cloudwatch_log_group" {
    defaults = { arn = "arn:aws:logs:us-east-1:000000000000:log-group:/ecs/ops-demo-review" }
  }

}

override_resource {
  target          = aws_route_table.tasks
  override_during = plan
  values          = { id = "rtb-00000000000000001" }
}

override_resource {
  target          = aws_route_table.database
  override_during = plan
  values          = { id = "rtb-00000000000000002" }
}

override_resource {
  target          = aws_security_group.tasks
  override_during = plan
  values          = { id = "sg-00000000000000001", ingress = [] }
}

override_resource {
  target          = aws_security_group.database
  override_during = plan
  values          = { id = "sg-00000000000000002" }
}

override_resource {
  target          = aws_secretsmanager_secret.database["api"]
  override_during = plan
  values          = { arn = "arn:aws:secretsmanager:us-east-1:000000000000:secret:example-api" }
}

override_resource {
  target          = aws_secretsmanager_secret.database["worker"]
  override_during = plan
  values          = { arn = "arn:aws:secretsmanager:us-east-1:000000000000:secret:example-worker" }
}

override_resource {
  target          = aws_secretsmanager_secret.database["migrate"]
  override_during = plan
  values          = { arn = "arn:aws:secretsmanager:us-east-1:000000000000:secret:example-migrate" }
}

override_resource {
  target          = aws_ecs_task_definition.setup["migrate"]
  override_during = plan
  values          = { arn = "arn:aws:ecs:us-east-1:000000000000:task-definition/ops-demo-review-migrate:1" }
}

override_resource {
  target          = aws_sqs_queue.source[0]
  override_during = plan
  values = {
    arn = "arn:aws:sqs:us-east-1:000000000000:ops-demo-review-jobs"
    url = "https://sqs.us-east-1.amazonaws.com/000000000000/ops-demo-review-jobs"
  }
}

override_resource {
  target          = aws_sqs_queue.dead_letter[0]
  override_during = plan
  values = {
    arn = "arn:aws:sqs:us-east-1:000000000000:ops-demo-review-jobs-dlq"
    url = "https://sqs.us-east-1.amazonaws.com/000000000000/ops-demo-review-jobs-dlq"
  }
}

override_resource {
  target          = aws_iam_role.broker_task[0]
  override_during = plan
  values          = { arn = "arn:aws:iam::000000000000:role/ops-demo-review-broker-task" }
}

override_resource {
  target          = aws_iam_role.execution["broker"]
  override_during = plan
  values          = { arn = "arn:aws:iam::000000000000:role/ops-demo-review-broker-exec" }
}

override_resource {
  target          = aws_secretsmanager_secret.database["relay"]
  override_during = plan
  values          = { arn = "arn:aws:secretsmanager:us-east-1:000000000000:secret:example-relay" }
}

override_resource {
  target          = aws_secretsmanager_secret.database["consume"]
  override_during = plan
  values          = { arn = "arn:aws:secretsmanager:us-east-1:000000000000:secret:example-consumer" }
}

variables {
  region     = "us-east-1"
  account_id = "000000000000"
  run_id     = "review"
  expires_at = "2030-01-01T00:00:00Z"
  zone_ids   = ["use1-az1", "use1-az2"]
}

run "foundation_has_private_database_and_no_task_definitions" {
  command = plan


  assert {
    condition     = !strcontains(aws_security_group.database.description, "'")
    error_message = "The security group description must not contain an apostrophe."
  }

  assert {
    condition = (
      length(aws_sqs_queue.source) == 0 && length(aws_sqs_queue.dead_letter) == 0 &&
      length(aws_iam_role.broker_task) == 0 && length(aws_ecs_task_definition.broker) == 0 &&
      length(aws_secretsmanager_secret.database) == 3
    )
    error_message = "Managed SQS resources and extra secrets must be opt-in."
  }

  assert {
    condition     = aws_db_instance.demo.publicly_accessible == false && aws_db_instance.demo.storage_encrypted && aws_db_instance.demo.manage_master_user_password
    error_message = "RDS must be private, encrypted, and manage its own master password."
  }

  assert {
    condition     = aws_db_instance.demo.multi_az == false && aws_db_instance.demo.instance_class == "db.t4g.micro" && aws_db_instance.demo.allocated_storage == 20 && aws_db_instance.demo.storage_type == "gp3"
    error_message = "The demo database must match the costed configuration."
  }

  assert {
    condition = contains(
      [for parameter in aws_db_parameter_group.demo.parameter : parameter.value if parameter.name == "rds.force_ssl"],
      "1"
    )
    error_message = "The database must require TLS."
  }

  assert {
    condition = (
      length(aws_subnet.database) == 2 &&
      alltrue([for subnet in aws_subnet.database : !subnet.map_public_ip_on_launch]) &&
      alltrue([for association in aws_route_table_association.database : association.route_table_id == aws_route_table.database.id]) &&
      aws_route.task_internet.route_table_id != aws_route_table.database.id
    )
    error_message = "Database subnets must span two zones and use the isolated route table."
  }

  assert {
    condition = (
      length(aws_security_group.tasks.ingress) == 0 &&
      aws_vpc_security_group_ingress_rule.database.referenced_security_group_id == aws_security_group.tasks.id &&
      aws_vpc_security_group_ingress_rule.database.from_port == 5432 &&
      aws_vpc_security_group_ingress_rule.database.to_port == 5432 &&
      aws_vpc_security_group_egress_rule.task_https.from_port == 443 &&
      aws_vpc_security_group_egress_rule.task_https.to_port == 443
    )
    error_message = "The task must have no ingress and RDS must accept only PostgreSQL from the task security group."
  }

  assert {
    condition     = length(aws_ecs_task_definition.setup) == 0 && length(aws_ecs_task_definition.app) == 0
    error_message = "The foundation must not register tasks before an image digest is known."
  }
}

run "image_allows_setup_but_not_application" {
  command = plan


  assert {
    condition = alltrue([
      for task in aws_ecs_task_definition.setup :
      length(jsondecode(task.container_definitions)[0].mountPoints) == 0 &&
      length(jsondecode(task.container_definitions)[0].portMappings) == 0 &&
      length(jsondecode(task.container_definitions)[0].systemControls) == 0 &&
      length(jsondecode(task.container_definitions)[0].volumesFrom) == 0 &&
      length(jsondecode(task.container_definitions)[0].linuxParameters.capabilities.add) == 0 &&
      toset(jsondecode(task.container_definitions)[0].linuxParameters.capabilities.drop) == toset(["ALL"])
    ])
    error_message = "Container definitions must preserve normalized empty arrays and drop all capabilities."
  }

  variables {
    image_digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  }

  assert {
    condition     = toset(keys(aws_ecs_task_definition.setup)) == toset(["bootstrap", "migrate"]) && length(aws_ecs_task_definition.app) == 0
    error_message = "The image alone cannot unlock the application."
  }

  assert {
    condition = alltrue([
      for task in aws_ecs_task_definition.setup :
      task.cpu == "256" && task.memory == "512" &&
      endswith(jsondecode(task.container_definitions)[0].image, "@${var.image_digest}")
    ])
    error_message = "Both setup tasks must use the pinned image and costed size."
  }

  assert {
    condition = alltrue(flatten([
      for kind, policy in aws_iam_role_policy.execution : [
        for statement in jsondecode(policy.policy).Statement :
        statement.Resource == "*" ? toset(statement.Action) == toset(["ecr:GetAuthorizationToken"]) : true
      ]
    ]))
    error_message = "Only the ECR authorization token call may have an unscoped resource."
  }

  assert {
    condition = (
      length(toset(local.role_secrets.bootstrap)) == 4 &&
      toset(local.role_secrets.migrate) == toset([aws_secretsmanager_secret.database["migrate"].arn]) &&
      toset(local.role_secrets.app) == toset([aws_secretsmanager_secret.database["api"].arn, aws_secretsmanager_secret.database["worker"].arn]) &&
      one(jsondecode(aws_iam_role.execution["app"].assume_role_policy).Statement).Condition.StringEquals["aws:SourceAccount"] == var.account_id
    )
    error_message = "Execution roles must have separate secret access and same-account ECS trust."
  }
}

run "failed_migration_cannot_register_application" {
  command = plan

  variables {
    image_digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    migration_receipt = {
      task_arn            = "arn:aws:ecs:us-east-1:000000000000:task/ops-demo-review/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      task_definition_arn = "arn:aws:ecs:us-east-1:000000000000:task-definition/ops-demo-review-migrate:1"
      image_digest        = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      schema_revision     = "c9a70f16b842"
      exit_code           = 1
    }
  }

  expect_failures = [aws_ecs_task_definition.app]
}

run "receipt_for_another_release_is_rejected" {
  command = plan

  variables {
    image_digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    migration_receipt = {
      task_arn            = "arn:aws:ecs:us-east-1:000000000000:task/ops-demo-review/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      task_definition_arn = "arn:aws:ecs:us-east-1:000000000000:task-definition/ops-demo-review-migrate:1"
      image_digest        = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
      schema_revision     = "c9a70f16b842"
      exit_code           = 0
    }
  }

  expect_failures = [aws_ecs_task_definition.app]
}

run "successful_migration_unlocks_bounded_same_task_smoke" {
  command = plan

  variables {
    image_digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    migration_receipt = {
      task_arn            = "arn:aws:ecs:us-east-1:000000000000:task/ops-demo-review/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      task_definition_arn = "arn:aws:ecs:us-east-1:000000000000:task-definition/ops-demo-review-migrate:1"
      image_digest        = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      schema_revision     = "c9a70f16b842"
      exit_code           = 0
    }
  }

  assert {
    condition = (
      length(aws_ecs_task_definition.app) == 1 &&
      aws_ecs_task_definition.app[0].task_role_arn == null &&
      aws_ecs_task_definition.app[0].cpu == "512" &&
      aws_ecs_task_definition.app[0].memory == "1024" &&
      toset([for container in jsondecode(aws_ecs_task_definition.app[0].container_definitions) : container.name]) ==
      toset(["schema-gate", "api", "worker", "smoke"])
    )
    error_message = "The one-shot application uses one task with the costed size and no task IAM role."
  }

  assert {
    condition = alltrue([
      for container in jsondecode(aws_ecs_task_definition.app[0].container_definitions) :
      container.readonlyRootFilesystem && container.user == "10001:10001" &&
      endswith(container.image, "@${var.image_digest}") &&
      try(length(container.portMappings) == 0, true) &&
      alltrue([for item in try(container.environment, []) : !can(regex("PASSWORD|DATABASE_URL", item.name))])
    ])
    error_message = "All containers must be non-root and read-only, use the pinned image, publish no ports, and keep secrets out of plaintext configuration."
  }

  assert {
    condition = alltrue([
      for container in local.app_containers : one(container.dependsOn).containerName == "schema-gate" && one(container.dependsOn).condition == "SUCCESS"
    ]) && local.smoke.essential && local.smoke.startTimeout == 60 && local.smoke.dependsOn[0].condition == "HEALTHY"
    error_message = "API and worker must wait for a successful schema check. A bounded essential smoke container must wait for API health."
  }
}

run "wrong_region_zones_are_rejected" {
  command = plan
  variables {
    region = "ap-south-1"
  }
  expect_failures = [aws_vpc.demo]
}

run "sydney_accepts_confirmed_zones_and_regional_queues" {
  command = plan
  variables {
    region             = "ap-southeast-2"
    zone_ids           = ["apse2-az3", "apse2-az1"]
    enable_managed_sqs = true
  }
  assert {
    condition = (
      aws_subnet.tasks.availability_zone_id == "apse2-az3" &&
      toset(keys(aws_subnet.database)) == toset(["apse2-az3", "apse2-az1"]) &&
      aws_db_instance.demo.ca_cert_identifier == "rds-ca-rsa2048-g1" &&
      local.source_url == "https://sqs.ap-southeast-2.amazonaws.com/000000000000/ops-demo-review-jobs"
    )
    error_message = "Sydney must use the selected Sydney zones, the existing RDS CA type and a regional SQS endpoint."
  }
}

run "sydney_rejects_mixed_region_zones" {
  command = plan
  variables {
    region   = "ap-southeast-2"
    zone_ids = ["apse2-az2", "aps1-az1"]
  }
  expect_failures = [aws_vpc.demo]
}

run "sydney_rejects_unconfirmed_zone" {
  command = plan
  variables {
    region   = "ap-southeast-2"
    zone_ids = ["apse2-az1", "apse2-az4"]
  }
  expect_failures = [var.zone_ids]
}

run "name_accepts_a_single_interior_hyphen" {
  command = plan
  variables {
    run_id = "review-1"
  }
  assert {
    condition     = aws_db_instance.demo.identifier == "ops-demo-review-1" && aws_ecr_repository.demo.name == aws_db_instance.demo.identifier
    error_message = "A valid run ID must yield a common RDS and ECR resource name."
  }
}

run "name_rejects_trailing_hyphen" {
  command = plan
  variables {
    run_id = "review-"
  }
  expect_failures = [var.run_id]
}

run "name_rejects_consecutive_hyphens" {
  command = plan
  variables {
    run_id = "review--1"
  }
  expect_failures = [var.run_id]
}

run "managed_queues_still_require_migration_before_tasks" {
  command = plan
  variables {
    enable_managed_sqs = true
    image_digest       = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  }

  assert {
    condition = (
      length(aws_sqs_queue.source) == 1 && length(aws_sqs_queue.dead_letter) == 1 &&
      length(aws_ecs_task_definition.app) == 0 && length(aws_ecs_task_definition.broker) == 0 &&
      alltrue([for task in aws_ecs_task_definition.setup : task.task_role_arn == null])
    )
    error_message = "Managed foundation and setup may exist before migration, with task IAM unavailable to setup."
  }

  assert {
    condition = (
      aws_sqs_queue.source[0].name == "ops-demo-review-jobs" &&
      aws_sqs_queue.dead_letter[0].name == "ops-demo-review-jobs-dlq" &&
      !aws_sqs_queue.source[0].fifo_queue && !aws_sqs_queue.dead_letter[0].fifo_queue &&
      aws_sqs_queue.source[0].sqs_managed_sse_enabled && aws_sqs_queue.dead_letter[0].sqs_managed_sse_enabled &&
      aws_sqs_queue.source[0].visibility_timeout_seconds == 60 &&
      aws_sqs_queue.source[0].message_retention_seconds < aws_sqs_queue.dead_letter[0].message_retention_seconds &&
      jsondecode(aws_sqs_queue.source[0].redrive_policy).maxReceiveCount == 8 &&
      jsondecode(aws_sqs_queue.source[0].redrive_policy).deadLetterTargetArn == aws_sqs_queue.dead_letter[0].arn &&
      jsondecode(aws_sqs_queue_redrive_allow_policy.dead_letter[0].redrive_allow_policy).redrivePermission == "byQueue" &&
      one(jsondecode(aws_sqs_queue_redrive_allow_policy.dead_letter[0].redrive_allow_policy).sourceQueueArns) == aws_sqs_queue.source[0].arn
    )
    error_message = "The encrypted standard queues must share the exact redrive pairing and reviewed settings."
  }

  assert {
    condition = alltrue([
      for name, queue in { source = aws_sqs_queue.source[0], dead_letter = aws_sqs_queue.dead_letter[0] } :
      aws_sqs_queue_policy.https_only[name].queue_url == queue.url &&
      one(jsondecode(aws_sqs_queue_policy.https_only[name].policy).Statement).Effect == "Deny" &&
      one(jsondecode(aws_sqs_queue_policy.https_only[name].policy).Statement).Resource == queue.arn &&
      one(jsondecode(aws_sqs_queue_policy.https_only[name].policy).Statement).Principal == "*" &&
      one(jsondecode(aws_sqs_queue_policy.https_only[name].policy).Statement).Action == "sqs:*" &&
      one(jsondecode(aws_sqs_queue_policy.https_only[name].policy).Statement).Condition.Bool["aws:SecureTransport"] == "false"
    ])
    error_message = "Both queue policies must deny insecure transport to all principals for the named queue."
  }
}

run "managed_failed_receipt_blocks_both_task_types" {
  command = plan
  variables {
    enable_managed_sqs = true
    image_digest       = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    migration_receipt = {
      task_arn            = "arn:aws:ecs:us-east-1:000000000000:task/ops-demo-review/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      task_definition_arn = "arn:aws:ecs:us-east-1:000000000000:task-definition/ops-demo-review-migrate:1"
      image_digest        = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      schema_revision     = "c9a70f16b842"
      exit_code           = 1
    }
  }
  expect_failures = [aws_ecs_task_definition.app, aws_ecs_task_definition.broker]
}

run "managed_success_splits_execution_and_task_roles" {
  command = plan
  variables {
    enable_managed_sqs = true
    image_digest       = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    migration_receipt = {
      task_arn            = "arn:aws:ecs:us-east-1:000000000000:task/ops-demo-review/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      task_definition_arn = "arn:aws:ecs:us-east-1:000000000000:task-definition/ops-demo-review-migrate:1"
      image_digest        = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      schema_revision     = "c9a70f16b842"
      exit_code           = 0
    }
  }

  assert {
    condition = (
      aws_ecs_task_definition.app[0].task_role_arn == null &&
      toset([for container in jsondecode(aws_ecs_task_definition.app[0].container_definitions) : container.name]) ==
      toset(["schema-gate", "api", "smoke"]) &&
      local.smoke.essential && one(local.smoke.dependsOn).containerName == "api" &&
      one(local.smoke.dependsOn).condition == "HEALTHY" &&
      length(local.role_secrets.app) == 1 && one(local.role_secrets.app) == aws_secretsmanager_secret.database["api"].arn
    )
    error_message = "Managed smoke uses the gated loopback API without a worker, worker secret or task role."
  }

  assert {
    condition = (
      aws_ecs_task_definition.broker[0].task_role_arn == aws_iam_role.broker_task[0].arn &&
      aws_ecs_task_definition.broker[0].execution_role_arn == aws_iam_role.execution["broker"].arn &&
      aws_ecs_task_definition.broker[0].cpu == "512" && aws_ecs_task_definition.broker[0].memory == "1024" &&
      toset([for container in jsondecode(local.broker_container_definitions) : container.name]) ==
      toset(["broker-schema-gate", "relay", "consume"]) &&
      alltrue([for container in jsondecode(local.broker_container_definitions) : container.readonlyRootFilesystem &&
      container.user == "10001:10001" && try(length(container.portMappings) == 0, true)]) &&
      alltrue([
        for container in jsondecode(local.broker_container_definitions) : container.essential && container.stopTimeout == 35 &&
        one(container.dependsOn).containerName == "broker-schema-gate" &&
        one(container.dependsOn).condition == "SUCCESS" if container.name != "broker-schema-gate"
      ]) &&
      toset(local.role_secrets.broker) == toset([
        aws_secretsmanager_secret.database["relay"].arn, aws_secretsmanager_secret.database["consume"].arn
      ])
    )
    error_message = "Only the schema-gated bounded broker task gets SQS IAM and the two broker DB secrets."
  }

  assert {
    condition = (
      toset(jsondecode(aws_iam_role_policy.broker_task[0].policy).Statement[0].Action) == toset([
        "sqs:SendMessage", "sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:ChangeMessageVisibility", "sqs:GetQueueAttributes"
      ]) &&
      jsondecode(aws_iam_role_policy.broker_task[0].policy).Statement[0].Resource == aws_sqs_queue.source[0].arn &&
      toset(jsondecode(aws_iam_role_policy.broker_task[0].policy).Statement[1].Action) == toset(["sqs:GetQueueAttributes"]) &&
      jsondecode(aws_iam_role_policy.broker_task[0].policy).Statement[1].Resource == aws_sqs_queue.dead_letter[0].arn &&
      length(jsondecode(aws_iam_role_policy.broker_task[0].policy).Statement) == 2 &&
      alltrue([for role in aws_iam_role_policy.execution : !strcontains(lower(role.policy), "sqs:")])
    )
    error_message = "Only the broker task role can use the exact source queue and read DLQ attributes."
  }
}

run "queue_alarms_default_off" {
  command = plan

  assert {
    condition     = length(aws_cloudwatch_metric_alarm.queue) == 0
    error_message = "Default deployment must not incur CloudWatch alarm charges."
  }
}

run "managed_queues_do_not_implicitly_enable_alarms" {
  command = plan

  variables {
    enable_managed_sqs = true
  }

  assert {
    condition     = length(aws_cloudwatch_metric_alarm.queue) == 0
    error_message = "Managed queue activation must not implicitly activate paid alarms."
  }
}

run "alarms_without_managed_queues_are_rejected" {
  command = plan

  variables {
    enable_cloudwatch_alarms = true
  }

  expect_failures = [var.enable_cloudwatch_alarms]
}

run "approved_queue_alarms_are_scoped_and_have_no_actions" {
  command = plan

  variables {
    enable_managed_sqs       = true
    enable_cloudwatch_alarms = true
  }

  assert {
    condition     = toset(keys(aws_cloudwatch_metric_alarm.queue)) == toset(["backlog-age", "backlog-depth", "dead-letter"])
    error_message = "Exactly three approved native alarms are permitted."
  }

  assert {
    condition = alltrue([
      for key, alarm in aws_cloudwatch_metric_alarm.queue :
      alarm.alarm_name == "ops-demo-review-${key}" &&
      alarm.namespace == "AWS/SQS" && alarm.statistic == "Maximum" &&
      alarm.period == 60 && alarm.treat_missing_data == "notBreaching" &&
      alarm.actions_enabled == false &&
      length(alarm.alarm_actions) == 0 && length(alarm.ok_actions) == 0 &&
      length(alarm.insufficient_data_actions) == 0 &&
      alarm.dimensions == tomap({ QueueName = key == "dead-letter" ? "ops-demo-review-jobs-dlq" : "ops-demo-review-jobs" })
    ])
    error_message = "Alarm dimensions, missing-data behavior and disabled actions must remain exact."
  }

  assert {
    condition = (
      aws_cloudwatch_metric_alarm.queue["backlog-age"].metric_name == "ApproximateAgeOfOldestMessage" &&
      aws_cloudwatch_metric_alarm.queue["backlog-age"].comparison_operator == "GreaterThanThreshold" &&
      aws_cloudwatch_metric_alarm.queue["backlog-age"].threshold == 60 &&
      aws_cloudwatch_metric_alarm.queue["backlog-age"].evaluation_periods == 3 &&
      aws_cloudwatch_metric_alarm.queue["backlog-age"].datapoints_to_alarm == 2 &&
      aws_cloudwatch_metric_alarm.queue["backlog-depth"].metric_name == "ApproximateNumberOfMessagesVisible" &&
      aws_cloudwatch_metric_alarm.queue["backlog-depth"].comparison_operator == "GreaterThanOrEqualToThreshold" &&
      aws_cloudwatch_metric_alarm.queue["backlog-depth"].threshold == 100 &&
      aws_cloudwatch_metric_alarm.queue["backlog-depth"].evaluation_periods == 3 &&
      aws_cloudwatch_metric_alarm.queue["backlog-depth"].datapoints_to_alarm == 2 &&
      aws_cloudwatch_metric_alarm.queue["dead-letter"].metric_name == "ApproximateNumberOfMessagesVisible" &&
      aws_cloudwatch_metric_alarm.queue["dead-letter"].comparison_operator == "GreaterThanOrEqualToThreshold" &&
      aws_cloudwatch_metric_alarm.queue["dead-letter"].threshold == 1 &&
      aws_cloudwatch_metric_alarm.queue["dead-letter"].evaluation_periods == 1 &&
      aws_cloudwatch_metric_alarm.queue["dead-letter"].datapoints_to_alarm == 1
    )
    error_message = "Alarm thresholds, metrics and evaluation windows must match the reviewed design."
  }
}
