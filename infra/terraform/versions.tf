terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  # Local state: this module is validated, not deployed. In a real account use a remote
  # backend, e.g. backend "s3" { bucket = "...", key = "cdc-lakehouse.tfstate", use_lockfile = true }.
}
