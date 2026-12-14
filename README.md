# cdc-lakehouse

Streaming change-data-capture (CDC) pipeline into a lakehouse, runnable on a laptop.

> Work in progress. See [PROGRESS.md](PROGRESS.md).

**Flow:** Postgres (orders/payments app, synthetic data) → Debezium reads the WAL → Kafka →
PySpark Structured Streaming → Delta Lake bronze / silver / gold → Great Expectations checks → marts.
Airflow runs the batch steps.

**Stack:** Postgres 17 · Debezium 3.6 · Apache Kafka 4 (KRaft) · PySpark 4 + Delta Lake 4 ·
S3-compatible storage (SeaweedFS; MinIO CE is no longer maintained) · Great Expectations (GX Core 1.x) ·
Airflow 3 · Terraform (AWS) · Databricks Asset Bundle.

## Dev quickstart

```bash
make install   # needs uv
make check     # lint + typecheck + unit tests
```

All data is synthetic. Everything runs locally; cloud parts are noted where they were or were not run.
