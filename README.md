# cdc-lakehouse

Log-based change data capture from Postgres into a Delta Lake lakehouse, with data-quality gates,
orchestration, and the same Spark code packaged for AWS and Databricks. The whole stack runs on a
laptop with `docker compose` and one `make demo`.

![demo](docs/demo.gif)

**Stack:** Postgres 17 · Debezium 3.7 (Kafka Connect, pgoutput) · Apache Kafka 4.4 (KRaft) ·
PySpark 4.3 Structured Streaming · Delta Lake 4.5 · S3-compatible storage (SeaweedFS; MinIO CE is
no longer maintained) · Great Expectations (GX Core 1.25) · Airflow 3.4 · Terraform (AWS S3, Glue,
IAM, KMS) · Databricks Asset Bundle (serverless) · uv, ruff, mypy (strict), pytest, GitHub Actions.

## Architecture

```mermaid
flowchart LR
    gen[Synthetic traffic<br/>inserts, updates, deletes] --> pg[(Postgres 17<br/>customers, orders, payments)]
    pg -- WAL / pgoutput --> dbz[Debezium<br/>Kafka Connect]
    dbz --> kafka[[Kafka 4<br/>topic per table]]
    kafka -- Structured Streaming<br/>exactly-once --> bronze[(bronze<br/>raw CDC events)]
    bronze -- MERGE, newest LSN wins,<br/>soft deletes --> silver[(silver<br/>current state)]
    silver -- row rules --> quar[(quarantine)]
    silver -- GX gates --> gold[(gold marts<br/>daily_revenue, customer_ltv)]
    gold --> meta[(meta<br/>quality results, metrics)]
    airflow{{Airflow 3<br/>hourly, maintenance, rebuild}} -. runs .-> bronze & silver & gold
    subgraph lake [Delta Lake on S3 API: SeaweedFS locally, S3 or a UC volume in the cloud]
        bronze
        silver
        quar
        gold
        meta
    end
```

## Quickstart

Needs Docker (about 4 GB of memory free for the core stack, about 6 GB with Airflow) and
[uv](https://docs.astral.sh/uv/).

```bash
make install   # Python deps for the generator and tests
make demo      # stack up -> CDC -> bronze -> silver -> live update/delete -> verify -> quality + gold -> metrics
```

`make demo` ends by comparing silver with Postgres (`make verify`): same live keys per table and
identical order status/amount. `make help` lists every target. `make down` stops everything and deletes the data.

| Command | What it does |
|---|---|
| `make seed EVENTS=300` | more synthetic traffic (inserts, updates, deletes, a few bad rows on purpose) |
| `make pipeline` / `make stream` | catch up Kafka -> bronze -> silver and stop / run continuously (~10 s latency) |
| `make quality` | quarantine bad rows, run GX gates, rebuild gold |
| `make sql Q="select * from gold_daily_revenue"` | query any lake table (`<layer>_<table>`) |
| `make metrics` | Kafka lag, row counts, freshness |
| `make airflow` | Airflow UI at http://localhost:8080 |
| `make integration` | end-to-end test against the running stack |

## Layers

| Layer | What it holds | How it is written |
|---|---|---|
| Source | Postgres `customers`, `orders`, `payments` + a synthetic traffic generator | inserts, updates, deletes |
| CDC | Debezium reads the WAL (pgoutput) into one Kafka topic per table | initial snapshot, then live changes |
| Bronze | `bronze/cdc_events`: every event, raw JSON + offsets, partitioned by table | append-only stream, exactly-once via checkpoint |
| Silver | `silver/<table>`: current state per primary key, typed | MERGE per micro-batch, newest change wins |
| Quarantine | `quarantine/<table>`: rows failing a row rule, with `_failed_rules`; `quarantine/cdc_events`: events that cannot be applied | rebuilt each quality run / idempotent append |
| Gold | `gold/daily_revenue`, `gold/customer_ltv` (per currency) | full rebuild from valid silver, only if all GX gates pass |
| Meta | `meta/quality_results`, `meta/pipeline_metrics` | appended by every quality / metrics run |

## Design decisions

- **Exactly-once into bronze:** the Delta sink commits each micro-batch together with its Kafka
  offsets in the checkpoint, so a restart neither loses nor duplicates rows.
- **Ordering:** a change only overwrites a silver row if its WAL position (LSN, Kafka offset as
  tie-break) is newer. Replays and late or out-of-order events cannot move a row back in time.
- **Soft deletes:** deletes set `_is_deleted = true` and keep the LSN, so a late older update for a
  deleted key is recognised and ignored instead of bringing the row back.
- **Idempotency:** replaying a batch is a no-op (same LSN is not newer), so restarts and backfills
  are safe. Quarantine appends use Delta `txnAppId/txnVersion`, so a retried batch is written once.
- **Bronze keeps raw JSON:** a new source column never breaks ingestion; silver picks it up when its
  schema is extended (Delta schema auto-merge).
- **Two kinds of data-quality checks:** row rules (Spark SQL predicates) move each bad row to
  quarantine with the names of the rules it broke; Great Expectations suites then gate whole
  datasets on silver and on the new gold before it is written.
- **Referential checks run parent-first:** an order is valid only if its customer passed its rules,
  a payment only if its order did, so every gold mart sees the same rows.
- **One codebase, three targets:** the same package runs locally (SeaweedFS + static keys), on AWS
  (`S3_ENDPOINT=""`, instance-profile credentials) and on Databricks (runtime-managed storage, lake
  in a Unity Catalog volume), selected by environment, not by forks of the code.
- **TRUNCATE is not captured** (no per-row events); see [docs/runbook.md](docs/runbook.md).

## Data-quality rules

| Table | Row rules (fail -> quarantine) | GX gate (fail -> gold not refreshed) |
|---|---|---|
| customers | email format, country is 2 upper-case letters | id not null + unique, email unique, >= 1 row |
| orders | amount >= 0, known status, currency in EUR/GBP/USD, customer valid | id unique, status/currency in set, amount 0..100k, >= 1 row |
| payments | amount > 0, known method, order valid | id unique, method in set, amount >= 0.01 |
| gold | - | unique (date, currency) / (customer, currency), revenue and LTV >= 0 |

The generator writes a few "upstream bug" rows on purpose (bad emails, currency `XXX`), so
quarantine has something to show. Results of every run land in `meta/quality_results`.

## Orchestration (Airflow 3)

Each task runs one Spark job in the project's Spark image through `DockerOperator`, so Airflow only
orchestrates. Docker access goes through a socket proxy that allows only container and image calls.

| DAG | Schedule | Tasks |
|---|---|---|
| `cdc_lakehouse_hourly` | hourly | catch up bronze + silver, then quarantine + GX gates + gold, metrics |
| `cdc_lakehouse_maintenance` | daily | OPTIMIZE (compact small files), then VACUUM (7-day retention) |
| `cdc_lakehouse_rebuild` | manual | backfill: drop silver and replay it from bronze, then quality + gold |

Two run modes share the same checkpoints: **scheduled** (Airflow catch-up every hour) or
**continuous** (`make stream`). The continuous stream writes a heartbeat file; while it is fresh, the
hourly catch-up skips itself and OPTIMIZE / rebuild refuse to start. All Spark tasks share a 1-slot pool.

## Observability

`make metrics` prints and stores (in `meta/pipeline_metrics`) per-table Kafka consumer lag (end
offsets minus the bronze checkpoint), how far silver is behind bronze, row counts (all / live),
the age of the last commit and of the newest change. The metrics job's `--max-lag N` flag exits non-zero for alerting.
What to do when a number looks wrong: [docs/runbook.md](docs/runbook.md).

## Cloud

| Part | Where | Status |
|---|---|---|
| AWS: S3 lake + KMS, Glue Data Catalog (native Delta crawlers), least-privilege IAM | [`infra/terraform`](infra/terraform), [docs/aws.md](docs/aws.md) | **validated only** (`terraform validate`, tflint, checkov in CI); never applied, no AWS bill |
| Databricks: schema, volumes and a 3-task serverless job (bronze+silver, quality+gold, publish gold to Unity Catalog) | [`databricks.yml`](databricks.yml), [docs/databricks.md](docs/databricks.md) | **deployed and run on Databricks Free Edition** (serverless): all 3 tasks succeeded, all 5 GX gates passed, gold row counts and quarantine counts identical to the local lake |

Managed Kafka (MSK) is intentionally not in the Terraform; [docs/aws.md](docs/aws.md) explains why.

## Tests and CI

- **Unit tests** (`make test`, local Spark): envelope parsing, MERGE ordering, soft deletes,
  late events, idempotent replay, row rules, GX suites, metrics, config targets.
- **Integration test** (`make integration`): inserts orders in Postgres, updates one twice and
  deletes another, then checks silver shows newest-wins, the soft delete and an idempotent re-run.
- **CI** (GitHub Actions): ruff, mypy (strict), unit tests; Terraform fmt/validate/tflint/checkov.

## Limits (honest)

- All data is synthetic; volumes are demo-sized.
- Single-node Kafka and Kafka Connect, no replication or auth: a local stack, not a production cluster.
- Databricks Free Edition can't reach a laptop's Kafka, so the Databricks job replays the exported
  Kafka records from a volume; everything after bronze is the same code.
- Gold is fully rebuilt each run (fine at this size; incremental MERGE would be next).

## What I'd do in production

- MSK (or Confluent) with replication factor 3, TLS/IAM auth, and a schema registry (Avro/Protobuf)
  instead of schemaless JSON.
- Debezium heartbeats and replication-slot monitoring, so an idle source can't let WAL pile up.
- Unity Catalog tables (or Glue) as the only way to read the lake, with row/column access control.
- Incremental gold (MERGE on changed keys via Delta change data feed) instead of full rebuilds.
- Alerting on the metrics table (lag, freshness, quality failures) to a pager, and data contracts
  with the source team.
- Terraform remote state with locking, per-environment workspaces, and CI that runs `plan` on PRs.

## Repo layout

```
src/cdc_lakehouse/   generator, streaming (bronze, silver, pipeline), quality, batch, metrics, maintenance
jobs/                thin entry points the Spark image / Airflow / Databricks run
dags/                Airflow DAGs
connectors/          Debezium connector config
docker/              Postgres and Spark images
infra/terraform/     AWS (validated only)
databricks.yml       Databricks Asset Bundle (+ databricks/resources.yml)
tests/               unit + integration
docs/                runbook, AWS, Databricks notes
```

## License

MIT
