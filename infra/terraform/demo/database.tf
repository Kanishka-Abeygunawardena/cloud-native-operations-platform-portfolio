resource "aws_db_subnet_group" "demo" {
  name       = local.name
  subnet_ids = [for subnet in aws_subnet.database : subnet.id]
}

resource "aws_db_parameter_group" "demo" {
  name   = local.name
  family = "postgres18"

  parameter {
    name         = "rds.force_ssl"
    value        = "1"
    apply_method = "pending-reboot"
  }

  parameter {
    name  = "log_statement"
    value = "none"
  }

  parameter {
    name  = "log_min_error_statement"
    value = "panic"
  }
}

resource "aws_db_instance" "demo" {
  identifier                  = local.name
  engine                      = "postgres"
  engine_version              = "18.7"
  instance_class              = "db.t4g.micro"
  allocated_storage           = 20
  storage_type                = "gp3"
  storage_encrypted           = true
  db_name                     = local.database_name
  username                    = local.database_users.bootstrap
  manage_master_user_password = true
  port                        = 5432
  ca_cert_identifier          = "rds-ca-rsa2048-g1"
  db_subnet_group_name        = aws_db_subnet_group.demo.name
  parameter_group_name        = aws_db_parameter_group.demo.name
  vpc_security_group_ids      = [aws_security_group.database.id]
  publicly_accessible         = false
  multi_az                    = false
  backup_retention_period     = 1
  delete_automated_backups    = true
  skip_final_snapshot         = true
  deletion_protection         = false
  apply_immediately           = true
}

resource "aws_secretsmanager_secret" "database" {
  for_each = toset(concat(["api", "worker", "migrate"], var.enable_managed_sqs ? ["relay", "consume"] : []))
  name     = "${local.name}/postgres/${each.key}"
}
