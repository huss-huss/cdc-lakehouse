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
| Quarantine | `quarantine/<table>`: rows failing a row rule, with `_failed_rules`; `quarantine/cdc_events`: events that cannot be applied | rebuilt each quality run / idempotent append |
| Gold | `gold/daily_revenue`, `gold/customer_ltv` (per currency) | full rebuild from valid silver, only if all GX gates pass |

### Key design decisions
- **Ordering:** a change only overwrites a silver row if its WAL position (LSN, offset as
  tie-break) is newer. Replays and late or out-of-order events cannot move a row back in time.
- **Soft deletes:** deletes set `_is_deleted = true` and keep the LSN, so a late older update for a
  deleted key is recognised and ignored instead of bringing the row back.
- **Idempotency:** replaying a batch is a no-op (same LSN = not newer), so restarts are safe.
- **Bronze keeps raw JSON:** a new source column never breaks ingestion; silver picks it up when its
  schema is extended (Delta schema auto-merge).
- **Two kinds of data-quality checks:** row rules (Spark SQL predicates) move each bad row to
  quarantine with the names of the rules it broke; Great Expectations suites then gate whole
  datasets (uniqueness, allowed sets, ranges, row counts) on silver and on the new gold before it is
  written. Results are appended to `meta/quality_results`.
- **Referential checks run parent-first:** an order is valid only if its customer passed its rules,
  a payment only if its order did, so every gold mart sees the same rows.
- **TRUNCATE is not captured** (no per-row events); see [docs/runbook.md](docs/runbook.md).

## Orchestration (Airflow 3)

`make airflow` starts Airflow (UI at http://localhost:8080, no login, local only). Each task runs one
Spark job in the project's Spark image through `DockerOperator`, so Airflow only orchestrates.
Docker access goes through a socket proxy that allows only container and image calls.

| DAG | Schedule | Tasks |
|---|---|---|
| `cdc_lakehouse_hourly` | hourly | catch up bronze + silver, then quarantine + GX gates + gold |
| `cdc_lakehouse_maintenance` | daily | OPTIMIZE (compact small files), then VACUUM (7-day retention) |
| `cdc_lakehouse_rebuild` | manual | backfill: drop silver and replay it from bronze, then quality + gold |

Two run modes share the same checkpoints: **scheduled** (Airflow catch-up every hour) or
**continuous** (`make stream`, about 10 s latency). The continuous stream writes a heartbeat file.
While it is fresh, the hourly catch-up skips itself and OPTIMIZE / rebuild refuse to start, so the two
modes can't corrupt each other's checkpoints. All Airflow Spark tasks share a 1-slot pool.

## Data-quality rules

| Table | Row rules (fail -> quarantine) | GX gate (fail -> gold not refreshed) |
|---|---|---|
| customers | email format, country is 2 upper-case letters | id not null + unique, email unique, >= 1 row |
| orders | amount >= 0, known status, currency in EUR/GBP/USD, customer valid | id unique, status/currency in set, amount 0..100k, >= 1 row |
| payments | amount > 0, known method, order valid | id unique, method in set, amount >= 0.01 |
| gold | - | unique (date, currency) / (customer, currency), revenue and LTV >= 0 |

The generator writes a few "upstream bug" rows on purpose (bad emails, currency `XXX`), so
quarantine has something to show.

## Dev

```bash
make check     # ruff + mypy (strict) + unit tests (local Spark, needs Java 17/21)
```

All data is synthetic. Everything runs locally; cloud parts are noted where they were or were not run.
