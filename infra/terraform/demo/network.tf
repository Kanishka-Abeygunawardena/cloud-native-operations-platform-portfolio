resource "aws_vpc" "demo" {
  cidr_block           = "10.42.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = local.name }

  lifecycle {
    precondition {
      condition = (
        alltrue([for zone in var.zone_ids : startswith(zone, "${local.zone_prefixes[var.region]}-az")]) &&
        try(var.zone_ids[0] != "use1-az3", false)
      )
      error_message = "Use zones from the chosen region and avoid use1-az3 for ARM64 tasks."
    }
  }
}

resource "aws_internet_gateway" "tasks" {
  vpc_id = aws_vpc.demo.id
  tags   = { Name = local.name }
}

resource "aws_subnet" "tasks" {
  vpc_id                  = aws_vpc.demo.id
  availability_zone_id    = var.zone_ids[0]
  cidr_block              = "10.42.0.0/24"
  map_public_ip_on_launch = false
  tags                    = { Name = "${local.name}-tasks" }
}

resource "aws_subnet" "database" {
  for_each = { for index, zone in var.zone_ids : zone => index }

  vpc_id                  = aws_vpc.demo.id
  availability_zone_id    = each.key
  cidr_block              = cidrsubnet(aws_vpc.demo.cidr_block, 8, 10 + each.value)
  map_public_ip_on_launch = false
  tags                    = { Name = "${local.name}-database-${each.key}" }
}

resource "aws_route_table" "tasks" {
  vpc_id = aws_vpc.demo.id
}

resource "aws_route" "task_internet" {
  route_table_id         = aws_route_table.tasks.id
  destination_cidr_block = "0.0.0.0/0"
  gateway_id             = aws_internet_gateway.tasks.id
}

resource "aws_route_table_association" "tasks" {
  subnet_id      = aws_subnet.tasks.id
  route_table_id = aws_route_table.tasks.id
}

resource "aws_route_table" "database" {
  vpc_id = aws_vpc.demo.id
}

resource "aws_route_table_association" "database" {
  for_each = aws_subnet.database

  subnet_id      = each.value.id
  route_table_id = aws_route_table.database.id
}

resource "aws_security_group" "tasks" {
  name        = "${local.name}-tasks"
  description = "No ingress. Outbound HTTPS and database traffic only."
  vpc_id      = aws_vpc.demo.id
}

resource "aws_security_group" "database" {
  name        = "${local.name}-database"
  description = "PostgreSQL from the run task security group only."
  vpc_id      = aws_vpc.demo.id
}

resource "aws_vpc_security_group_egress_rule" "task_https" {
  security_group_id = aws_security_group.tasks.id
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  cidr_ipv4         = "0.0.0.0/0"
}

resource "aws_vpc_security_group_egress_rule" "task_database" {
  security_group_id            = aws_security_group.tasks.id
  referenced_security_group_id = aws_security_group.database.id
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
}

resource "aws_vpc_security_group_ingress_rule" "database" {
  security_group_id            = aws_security_group.database.id
  referenced_security_group_id = aws_security_group.tasks.id
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
}
