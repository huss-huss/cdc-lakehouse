# Provider and account lookups. Resources: storage.tf (S3 + KMS), catalog.tf (Glue), iam.tf (roles).

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      project    = var.project
      managed_by = "terraform"
    }
  }
}

data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}
