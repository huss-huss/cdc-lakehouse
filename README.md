# cdc-lakehouse

Streaming change-data-capture (CDC) pipeline into a lakehouse, runnable on a laptop.

> Work in progress. See [PROGRESS.md](PROGRESS.md).

**Flow:** Postgres (orders/payments app, synthetic data) → Debezium reads the WAL → Kafka →
PySpark Structured Streaming → Delta Lake bronze / silver / gold → Great Expectations checks → marts.
Airflow runs the batch steps.

**Stack:** Postgres 17 · Debezium 3.6 · Apache Kafka 4 (KRaft) · PySpark 4 + Delta Lake 4 ·
S3-compatible storage (SeaweedFS; MinIO CE is no longer maintained) · Great Expectations (GX Core 1.x) ·
Airflow 3 · Terraform (AWS) · Databricks Asset Bundle.

## Quickstart

Needs Docker (about 4 GB of memory free) and [uv](https://docs.astral.sh/uv/).

```bash
make install   # Python deps for the generator and tests
make demo      # stack up -> CDC -> bronze -> silver -> live update/delete -> verify
```

`make demo` ends by comparing silver with Postgres (`make verify`): same live keys per table and
identical order status/amount. Other targets: `make help`.

## Layers (so far)

| Layer | What it holds | How it is written |
|---|---|---|
| Source | Postgres `customers`, `orders`, `payments` + a synthetic traffic generator | inserts, updates, deletes |
| CDC | Debezium reads the WAL (pgoutput) into one Kafka topic per table | initial snapshot, then live changes |
| Bronze | `bronze/cdc_events`: every event, raw JSON + offsets, partitioned by table | append-only stream, exactly-once via checkpoint |
| Silver | `silver/<table>`: current state per primary key, typed | MERGE per micro-batch, newest change wins |

### Key design decisions
- **Ordering:** a change only overwrites a silver row if its WAL position (LSN, offset as
  tie-break) is newer. Replays and late or out-of-order events cannot move a row back in time.
- **Soft deletes:** deletes set `_is_deleted = true` and keep the LSN, so a late older update for a
  deleted key is recognised and ignored instead of bringing the row back.
- **Idempotency:** replaying a batch is a no-op (same LSN = not newer), so restarts are safe.
- **Bronze keeps raw JSON:** a new source column never breaks ingestion; silver picks it up when its
  schema is extended (Delta schema auto-merge).
- **TRUNCATE is not captured** (no per-row events); see [docs/runbook.md](docs/runbook.md).

## Dev

```bash
make check     # ruff + mypy (strict) + unit tests (local Spark, needs Java 17/21)
```

All data is synthetic. Everything runs locally; cloud parts are noted where they were or were not run.
