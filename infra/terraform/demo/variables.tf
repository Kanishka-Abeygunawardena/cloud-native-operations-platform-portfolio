variable "region" {
  type = string

  validation {
    condition     = contains(keys(local.zone_prefixes), var.region)
    error_message = "Choose N. Virginia, Mumbai, or Sydney."
  }
}

variable "account_id" {
  type        = string
  description = "Approved sandbox account ID. Terraform refuses other accounts."

  validation {
    condition     = can(regex("^[0-9]{12}$", var.account_id))
    error_message = "Supply a 12-digit account ID."
  }
}

variable "run_id" {
  type        = string
  description = "Unique identifier for this disposable deployment."

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,16}[a-z0-9]$", var.run_id)) && !strcontains(var.run_id, "--")
    error_message = "Use 3 to 18 lowercase letters, digits or hyphens. Start with a letter, end with a letter or digit, and use only single hyphens."
  }
}

variable "expires_at" {
  type        = string
  description = "Operator-owned cleanup deadline in UTC. The tag does not schedule cleanup."

  validation {
    condition     = can(formatdate("YYYY-MM-DD", var.expires_at)) && endswith(var.expires_at, "Z")
    error_message = "Supply an RFC 3339 UTC timestamp ending in Z."
  }
}

variable "zone_ids" {
  type        = list(string)
  description = "Two distinct Availability Zone IDs. The first must support ARM64 Fargate."

  validation {
    condition = (
      length(var.zone_ids) == 2 && length(distinct(var.zone_ids)) == 2 &&
      alltrue([for zone in var.zone_ids : can(regex("^((use1|aps1)-az[1-9][0-9]*|apse2-az[1-3])$", zone))])
    )
    error_message = "Supply two distinct Availability Zone IDs for the selected region."
  }
}

variable "image_digest" {
  type        = string
  default     = null
  description = "Approved ARM64 image digest in the deployment's ECR repository."

  validation {
    condition     = var.image_digest == null ? true : can(regex("^sha256:[0-9a-f]{64}$", var.image_digest))
    error_message = "Use an immutable sha256 image digest."
  }
}

variable "enable_managed_sqs" {
  type        = bool
  default     = false
  description = "Opt in to the managed SQS queues and a separate bounded broker task for this deployment."
}

variable "enable_cloudwatch_alarms" {
  type        = bool
  default     = false
  description = "Separately approve three standard SQS metric alarms for this temporary deployment."

  validation {
    condition     = !var.enable_cloudwatch_alarms || var.enable_managed_sqs
    error_message = "CloudWatch queue alarms require managed SQS."
  }
}

variable "migration_receipt" {
  description = "Nonsecret evidence read from the stopped migration task. Both task types also check the database at runtime."
  type = object({
    task_arn            = string
    task_definition_arn = string
    image_digest        = string
    schema_revision     = string
    exit_code           = number
  })
  default = null
}

locals {
  name          = "ops-demo-${var.run_id}"
  database_name = "operations_demo"
  schema_head   = "c9a70f16b842"
  database_users = {
    bootstrap = "demo_admin"
    migrate   = "demo_migrator"
    api       = "demo_api"
    worker    = "demo_worker"
    relay     = "demo_relay"
    consume   = "demo_consumer"
  }
  zone_prefixes = { us-east-1 = "use1", ap-south-1 = "aps1", ap-southeast-2 = "apse2" }
}
