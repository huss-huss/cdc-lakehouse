variable "region" {
  description = "AWS region for every resource."
  type        = string
  default     = "eu-west-1"
}

variable "project" {
  description = "Name prefix for resources."
  type        = string
  default     = "cdc-lakehouse"
}

variable "analyst_principal_arns" {
  description = "IAM principals (users/roles) allowed to assume the read-only gold analyst role."
  type        = list(string)
  default     = []
}

variable "noncurrent_version_days" {
  description = "Days to keep old object versions (Delta VACUUM handles current files)."
  type        = number
  default     = 30
}

variable "manage_catalog_encryption" {
  description = "Encrypt the account's whole Glue Data Catalog with the lake key. Account-wide; use only in a dedicated account."
  type        = bool
  default     = false
}
