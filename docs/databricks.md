# Databricks (Asset Bundle)

`databricks.yml` + `databricks/resources.yml` deploy the same `cdc_lakehouse` package to Databricks
as a **serverless job** (works on the free Databricks Free Edition).

## What gets deployed

- Unity Catalog schema `workspace.cdc_lakehouse` with two managed volumes:
  - `landing`: exported Kafka records (JSON lines), the job's input.
  - `lake`: the Delta tables (`bronze/`, `silver/`, `gold/`, `quarantine/`, `meta/`) and stream
    checkpoints, with the same layout as the S3 lake.
- Job `cdc-lakehouse-pipeline`, 3 tasks on serverless compute (environment 4, Python 3.12), with
  the package installed as a wheel (built by `uv build`):
  1. `bronze_silver`: `jobs/pipeline.py --once`: landing files -> bronze -> silver (MERGE).
  2. `quality_gold`: `jobs/batch.py`: quarantine, Great Expectations gates, gold.
  3. `publish_gold`: copies the gold Delta tables to Unity Catalog tables
     `workspace.cdc_lakehouse.gold_daily_revenue` / `gold_customer_ltv` for the SQL editor.
- `max_concurrent_runs: 1`: runs never overlap. Locally a heartbeat file does this job, but that
  needs the Hadoop JVM API, which serverless (Spark Connect) does not expose.

## What actually ran (2026-12-15, Databricks Free Edition)

`make databricks` deployed the bundle and the job ran on serverless compute: all three tasks
succeeded, all 5 Great Expectations gates passed, and the published Unity Catalog tables match
the local lake (`gold_daily_revenue` 3 rows, `gold_customer_ltv` 44 rows, same quarantine counts).
The job ran 3 times on the same landing data (two runs stopped on the serverless issues below); the final results above are after the re-runs, so re-running did not duplicate silver or gold.

Serverless differences found by running it, and fixed:
- No DataFrame caching on serverless: `persist()`/`cache()` are skipped there, and Great
  Expectations' Spark datasource uses `persist=False`.
- Schema evolution uses `MERGE ... withSchemaEvolution()` instead of a session config.
- Python script tasks run in a notebook kernel, where any `sys.exit()` (even 0) fails the task,
  so jobs exit only on failure.

## Why a replay instead of Kafka

Free Edition's serverless compute cannot reach Kafka on a laptop. So `make dbx-export` writes every
Kafka record (taken from bronze, which is a lossless copy: topic, partition, offset, key, value,
timestamp) as JSON lines, and the job's bronze step reads them with a file stream (`--source-dir`)
instead of the Kafka source. New files are picked up on the next run (exactly-once via checkpoint).
Everything after bronze is unchanged. In a real workspace with network access to Kafka/MSK, drop
`--source-dir` and set `KAFKA_BOOTSTRAP`.

Checked locally: replaying the export into a separate lake folder gives silver and gold tables
identical (`exceptAll` both ways = 0 rows) to the ones the live Kafka stream built.

## Code differences on Databricks (all in `config.py` / `streaming/spark.py`)

- `DATABRICKS_RUNTIME_VERSION` is set by the runtime: Spark comes from the runtime (no S3 keys,
  no Delta jars), and Postgres/S3 secrets are not required.
- Jobs can't set env vars on serverless, so the lake location comes from `--lake-root`.
- `foreachBatch` uses the batch DataFrame's own session (it runs in a separate process on Spark Connect).
- `sparkContext.setLogLevel` is skipped (no SparkContext on Spark Connect).

## Run it

Put these in `.env` (gitignored, never commit them):

```
DATABRICKS_HOST=https://<your-workspace>.cloud.databricks.com
DATABRICKS_TOKEN=<personal access token>
```

Then, with the local stack holding data (`make demo` first):

```bash
make databricks    # export -> bundle deploy -> upload to the landing volume -> run the job
```

Or step by step: `make dbx-export`, `make dbx-validate`, `make dbx-deploy`, `make dbx-upload`, `make dbx-run`.
Then in the SQL editor: `select * from workspace.cdc_lakehouse.gold_daily_revenue`.

Remove everything: `databricks bundle destroy`.
