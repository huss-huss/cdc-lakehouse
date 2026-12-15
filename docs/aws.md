# AWS (Terraform)

`infra/terraform/` describes the AWS side of the lakehouse. **It has been validated, not deployed**:
`make tf-check` (and CI) run `terraform fmt -check`, `terraform validate`, `tflint` (AWS ruleset) and
`checkov`. No AWS account was used, and no `terraform plan` or `apply` was run.

## What it creates

| File | Resources | Why |
|---|---|---|
| `storage.tf` | Lake bucket, access-log bucket, KMS key | Same layout as local SeaweedFS: `s3://<bucket>/<layer>/<table>` + `_checkpoints/`. Private, TLS-only, KMS-encrypted (bucket key on, since Delta writes many small files), versioned, old versions expire after 30 days. |
| `catalog.tf` | 5 Glue databases (bronze, silver, gold, quarantine, meta), 1 crawler per layer, optional catalog encryption | Crawlers register the Delta tables as **native Delta tables** so Athena, EMR and Databricks can query them by name. One database per layer, so names match the local `<layer>_<table>` views. |
| `iam.tf` | `pipeline`, `crawler` and optional `analyst` roles | Least privilege, see below. |

### IAM: who can do what

- **pipeline** (instance profile for EMR or Databricks classic compute): list the lake bucket,
  read/write/delete objects in it, and use the KMS key only through S3. **No Glue access**: the
  Spark jobs write Delta tables by path, and the crawlers register them.
- **crawler** (Glue service): read objects under the layer prefixes (not `_checkpoints/`), write
  tables only in its own five databases, write its own log groups.
- **analyst** (only made if `analyst_principal_arns` is set): read gold objects and the gold
  catalog database. Nothing else. (Athena workgroup and results bucket are out of scope.)

### checkov skips (each has a reason in the code)

- Cross-region replication: doubles storage cost; versioning + Delta time travel cover recovery.
- S3 event notifications: nothing consumes them; Airflow schedules the work.
- Access-log bucket: not logged itself (would loop) and uses SSE-S3 (S3 server access logging
  does not support a KMS-encrypted target bucket).
- Glue catalog encryption: an account-wide setting that `destroy` does not undo, so it is behind
  `manage_catalog_encryption` (default off). Turn it on only in a dedicated account.
- KMS key policy `"*"`: in a key policy, the resource `"*"` means "this key"; the account keeps
  key admin so the key cannot be orphaned.

## Why no MSK (managed Kafka)

Locally, Kafka and Debezium run in Docker. On AWS they would be **MSK** + **MSK Connect** (Debezium
plugin), with Postgres on RDS (`rds.logical_replication = 1`). They are left out of the Terraform on purpose:

- **Cost**: MSK bills per broker-hour (or per cluster-hour for MSK Serverless) around the clock,
  even when idle. That cost is wrong for a portfolio project.
- **Networking**: MSK needs a VPC, private subnets in 2-3 AZs, security groups and (for MSK
  Connect) an RDS source in the same network. That is a lot of Terraform that could only be
  checked with a real deploy.
- **Alternative**: for small CDC volumes, AWS DMS (Postgres -> Kinesis/S3) or Debezium Server
  on a small container avoids running a Kafka cluster.

## Using it for real (not done)

```bash
cd infra/terraform
terraform init            # add an S3 backend with use_lockfile = true first
terraform plan -var 'analyst_principal_arns=["arn:aws:iam::<acct>:role/<you>"]'
terraform apply
aws glue start-crawler --name cdc-lakehouse-silver   # after the first pipeline run
```

Then point the jobs at AWS: `LAKE_BUCKET=$(terraform output -raw lake_bucket)`. A code change is
needed first (not done yet): `config.py` defaults `S3_ENDPOINT` to SeaweedFS and requires static keys,
and `streaming/spark.py` always sets the endpoint, keys, path-style access and region `us-east-1`.
On AWS, the jobs must skip all of those when `S3_ENDPOINT` is empty, so S3A uses the instance profile,
and the region must match `var.region`.

Expected cost when idle: about $1/month for the KMS key plus S3 storage (pennies at demo size);
crawlers bill per run (DPU-minutes). Check the current AWS pricing pages before deploying.
