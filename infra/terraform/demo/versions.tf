terraform {
  required_version = "= 1.17.2"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "= 6.74.0"
    }
  }
}

provider "aws" {
  region              = var.region
  allowed_account_ids = [var.account_id]

  default_tags {
    tags = {
      Project   = "cloud-native-operations-platform"
      Purpose   = "temporary-demo"
      RunId     = var.run_id
      ExpiresAt = var.expires_at
    }
  }
}
