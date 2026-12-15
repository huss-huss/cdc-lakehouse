# Least privilege, one role per job:
#   pipeline - the Spark jobs (bronze/silver/gold). Read/write objects in the lake bucket. No Glue
#              access: jobs write Delta by path, crawlers register the tables.
#   crawler  - the Glue crawlers. Read-only on the lake, write only its own catalog databases.
#   analyst  - optional. Read-only on gold tables (catalog + objects), nothing else.

locals {
  arn_prefix  = "arn:${data.aws_partition.current.partition}"
  catalog_arn = "${local.arn_prefix}:glue:${var.region}:${local.account_id}:catalog"
  kms_via_s3  = "s3.${var.region}.amazonaws.com"
}

# --- pipeline (Spark on EC2-based compute: EMR, or a Databricks instance profile) ---

data "aws_iam_policy_document" "ec2_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "pipeline" {
  name               = "${var.project}-pipeline"
  assume_role_policy = data.aws_iam_policy_document.ec2_trust.json
}

resource "aws_iam_instance_profile" "pipeline" {
  name = "${var.project}-pipeline"
  role = aws_iam_role.pipeline.name
}

data "aws_iam_policy_document" "pipeline" {
  statement {
    sid       = "ListLake"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.lake.arn]
  }
  statement {
    sid       = "ReadWriteLakeObjects" # Delta needs delete for VACUUM and checkpoint cleanup
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
    resources = ["${aws_s3_bucket.lake.arn}/*"]
  }
  statement {
    sid       = "UseLakeKeyViaS3"
    actions   = ["kms:Decrypt", "kms:GenerateDataKey"]
    resources = [aws_kms_key.lake.arn]
    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = [local.kms_via_s3]
    }
  }
}

resource "aws_iam_role_policy" "pipeline" {
  name   = "lake-read-write"
  role   = aws_iam_role.pipeline.id
  policy = data.aws_iam_policy_document.pipeline.json
}

# --- Glue crawler ------------------------------------------------------------

data "aws_iam_policy_document" "glue_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_iam_role" "crawler" {
  name               = "${var.project}-crawler"
  assume_role_policy = data.aws_iam_policy_document.glue_trust.json
}

data "aws_iam_policy_document" "crawler" {
  statement {
    sid       = "ListLake"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.lake.arn]
  }
  statement {
    sid       = "ReadLayerObjects" # every layer, but not _checkpoints/
    actions   = ["s3:GetObject"]
    resources = [for layer in keys(local.lake_tables) : "${aws_s3_bucket.lake.arn}/${layer}/*"]
  }
  statement {
    sid       = "UseLakeKey" # S3 objects + encrypted catalog
    actions   = ["kms:Decrypt", "kms:GenerateDataKey", "kms:Encrypt"]
    resources = [aws_kms_key.lake.arn]
  }
  statement {
    sid = "WriteOwnCatalogTables"
    actions = [
      "glue:GetDatabase", "glue:GetTable", "glue:GetTables",
      "glue:CreateTable", "glue:UpdateTable",
      "glue:GetPartitions", "glue:BatchCreatePartition", "glue:BatchUpdatePartition",
    ]
    resources = concat(
      [local.catalog_arn],
      [for db in aws_glue_catalog_database.layer : db.arn],
      [for db in aws_glue_catalog_database.layer : "${local.arn_prefix}:glue:${var.region}:${local.account_id}:table/${db.name}/*"],
    )
  }
  statement {
    sid       = "CrawlerLogs"
    actions   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents", "logs:AssociateKmsKey"]
    resources = ["${local.arn_prefix}:logs:${var.region}:${local.account_id}:log-group:/aws-glue/crawlers*"]
  }
}

resource "aws_iam_role_policy" "crawler" {
  name   = "crawl-lake"
  role   = aws_iam_role.crawler.id
  policy = data.aws_iam_policy_document.crawler.json
}

# --- analyst (optional, read-only gold) --------------------------------------

data "aws_iam_policy_document" "analyst_trust" {
  count = length(var.analyst_principal_arns) > 0 ? 1 : 0
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "AWS"
      identifiers = var.analyst_principal_arns
    }
  }
}

resource "aws_iam_role" "analyst" {
  count              = length(var.analyst_principal_arns) > 0 ? 1 : 0
  name               = "${var.project}-analyst"
  assume_role_policy = data.aws_iam_policy_document.analyst_trust[0].json
}

data "aws_iam_policy_document" "analyst" {
  statement {
    sid       = "ListGoldOnly"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.lake.arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["gold/*"]
    }
  }
  statement {
    sid       = "ReadGoldObjects"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.lake.arn}/gold/*"]
  }
  statement {
    sid       = "DecryptLake"
    actions   = ["kms:Decrypt"]
    resources = [aws_kms_key.lake.arn]
  }
  statement {
    sid     = "ReadGoldCatalog"
    actions = ["glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:GetPartitions"]
    resources = [
      local.catalog_arn,
      aws_glue_catalog_database.layer["gold"].arn,
      "${local.arn_prefix}:glue:${var.region}:${local.account_id}:table/${aws_glue_catalog_database.layer["gold"].name}/*",
    ]
  }
}

resource "aws_iam_role_policy" "analyst" {
  count  = length(aws_iam_role.analyst)
  name   = "read-gold"
  role   = aws_iam_role.analyst[0].id
  policy = data.aws_iam_policy_document.analyst.json
}
