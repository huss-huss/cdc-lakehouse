output "lake_bucket" {
  description = "Set LAKE_BUCKET to this to point the Spark jobs at AWS."
  value       = aws_s3_bucket.lake.bucket
}

output "kms_key_arn" {
  description = "KMS key that encrypts the lake and the Glue catalog."
  value       = aws_kms_key.lake.arn
}

output "glue_databases" {
  description = "Glue database per lake layer."
  value       = { for k, db in aws_glue_catalog_database.layer : k => db.name }
}

output "crawler_names" {
  description = "Run these after a new table or schema change: aws glue start-crawler --name <name>."
  value       = [for c in aws_glue_crawler.layer : c.name]
}

output "pipeline_instance_profile_arn" {
  description = "Attach to EMR / Databricks clusters that run the Spark jobs."
  value       = aws_iam_instance_profile.pipeline.arn
}

output "analyst_role_arn" {
  description = "Read-only gold role (null when analyst_principal_arns is empty)."
  value       = one(aws_iam_role.analyst[*].arn)
}
