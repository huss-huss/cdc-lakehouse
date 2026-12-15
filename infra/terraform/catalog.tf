# Glue Data Catalog: one database per lake layer, so names match the local `<layer>_<table>` views
# (and quarantine.customers never clashes with silver.customers). Spark writes Delta by path; a
# Glue crawler per layer registers the tables as native Delta tables that Athena/EMR/Databricks can read.
# Delta keeps the schema in its own log, so crawlers only need to run when a table is added
# or its schema changes: they are on-demand (no schedule).

locals {
  lake_tables = {
    bronze     = ["cdc_events"]
    silver     = ["customers", "orders", "payments"]
    gold       = ["daily_revenue", "customer_ltv"]
    quarantine = ["cdc_events", "customers", "orders", "payments"]
    meta       = ["quality_results", "pipeline_metrics"]
  }
  db_prefix = replace(var.project, "-", "_")
}

resource "aws_glue_catalog_database" "layer" {
  for_each    = local.lake_tables
  name        = "${local.db_prefix}_${each.key}"
  description = "${each.key} layer of ${var.project} (Delta tables in s3://${local.lake_bucket}/${each.key}/)"
}

resource "aws_glue_crawler" "layer" {
  for_each               = local.lake_tables
  name                   = "${var.project}-${each.key}"
  database_name          = aws_glue_catalog_database.layer[each.key].name
  role                   = aws_iam_role.crawler.arn
  security_configuration = aws_glue_security_configuration.lake.name

  delta_target {
    delta_tables              = [for t in each.value : "s3://${local.lake_bucket}/${each.key}/${t}/"]
    write_manifest            = false
    create_native_delta_table = true
  }

  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE"
    delete_behavior = "LOG" # never drop a catalog table automatically
  }
}

# Account-wide singleton: encrypts ALL catalog metadata in the account/region with our key, and
# `terraform destroy` does not undo it. Off by default; turn on only in a dedicated account.
resource "aws_glue_data_catalog_encryption_settings" "this" {
  # checkov:skip=CKV_AWS_94:Optional (manage_catalog_encryption); account-wide setting.
  count = var.manage_catalog_encryption ? 1 : 0
  data_catalog_encryption_settings {
    encryption_at_rest {
      catalog_encryption_mode = "SSE-KMS"
      sse_aws_kms_key_id      = aws_kms_key.lake.arn
    }
    connection_password_encryption {
      return_connection_password_encrypted = true
      aws_kms_key_id                       = aws_kms_key.lake.arn
    }
  }
}

# Crawler logs and any S3 output it writes are encrypted with the same key.
resource "aws_glue_security_configuration" "lake" {
  name = "${var.project}-lake"

  encryption_configuration {
    cloudwatch_encryption {
      cloudwatch_encryption_mode = "SSE-KMS"
      kms_key_arn                = aws_kms_key.lake.arn
    }
    job_bookmarks_encryption {
      job_bookmarks_encryption_mode = "CSE-KMS"
      kms_key_arn                   = aws_kms_key.lake.arn
    }
    s3_encryption {
      s3_encryption_mode = "SSE-KMS"
      kms_key_arn        = aws_kms_key.lake.arn
    }
  }
}
