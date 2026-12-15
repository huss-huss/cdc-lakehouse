# Runbook

How to check the pipeline is healthy, and what to do when it is not. Commands assume the local
stack (`make up`); on Airflow the same jobs run as tasks of the `cdc_lakehouse_*` DAGs.

## Health check: `make metrics`
Prints one line per metric and appends them to `meta/pipeline_metrics` (query trends with
`make sql Q="select * from meta_pipeline_metrics order by run_ts desc"`). The hourly DAG runs it
after every run with `--max-lag 10000`, so the run fails (alerts) when lag is too high.

| Metric | Meaning | Healthy |
|---|---|---|
| `kafka_lag` (per topic) | Kafka messages the bronze stream has not read yet (latest offset minus the offset in the bronze checkpoint) | 0 right after a run; grows between scheduled runs |
| `silver_versions_behind` | Bronze Delta versions the silver stream has not merged yet | 0 after a run |
| `rows` / `rows_live` | Rows per lake table; for silver, rows not soft-deleted | `rows_live` = source row count (`make verify`) |
| `last_commit_age_s` | Seconds since the table was last written | below the schedule interval (1h) for bronze/silver |
| `newest_change_age_s` | Seconds since the newest source change in bronze/silver | grows when the source is idle; compare with source activity |

Lag is measured from the checkpoint because Spark does not commit offsets to a Kafka consumer group:
`kafka-consumer-groups.sh` shows nothing useful for this pipeline.

## Kafka lag keeps growing
1. Is anything consuming? Check the last Airflow `catch_up_bronze_silver` task, or whether
   `make stream` is running. With neither, lag grows by design until the next run.
2. Run `make pipeline` and watch for errors. If it fails on S3 (`Connection refused`), check
   SeaweedFS: `docker compose ps seaweedfs`.
3. If it runs but lag does not drop, the job may be too slow: look at the `numInputRows` and
   batch duration it logs; raise the Spark memory/cores in the DAG (`spark_job` in
   `dags/cdc_lakehouse.py`).
4. Kafka keeps data for 7 days (default retention). If the stream is down longer than that,
   unread events are lost: the bronze job fails with `OffsetOutOfRange`. Re-snapshot (below).

## Debezium connector failed
`curl -s localhost:8083/connectors/shop-postgres/status`. A `FAILED` task shows the error in
`trace`. Common causes: Postgres down or password changed (fix, then
`curl -X POST localhost:8083/connectors/shop-postgres/restart?includeTasks=true`), or the
replication slot was dropped (re-create the connector with `make connector`; it snapshots again,
and silver MERGE makes the replayed rows harmless).

While the connector is stopped, Postgres keeps WAL for the slot: disk use on the source grows.
Check with `select slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(),
restart_lsn)) from pg_replication_slots;`. If the connector will be down for long, drop the slot
and plan a re-snapshot instead of filling the source disk.

## Silver and Postgres disagree
Run `make verify`: it prints per-table key counts and exits non-zero on mismatch.
1. Run `make pipeline` first: the difference is often just events not processed yet.
2. Check `quarantine/cdc_events` (`make sql Q="select * from quarantine_cdc_events"`): events with
   no LSN or a broken envelope are parked there instead of merged.
3. If silver is really wrong (for example after a MERGE logic fix), rebuild silver from bronze (below).

## A quality gate failed
`make quality` exits 1 and gold is not refreshed (the previous gold stays). The failing
expectations are in `meta/quality_results`:
`make sql Q="select * from meta_quality_results where not success order by run_at desc"`.
Row-level rule failures do not fail the gate: those rows go to `quarantine/<table>` with
`_failed_rules`. The gate (Great Expectations, run on silver after quarantine and on the new gold) fails on what
should never reach it: an empty table, duplicate keys, null keys, values outside allowed sets or
ranges. The `failed` column names the expectations.

## Freshness alert (`last_commit_age_s` too high)
Bronze/silver not written for longer than the schedule: check the Airflow `cdc_lakehouse_hourly`
DAG is unpaused and its last runs. Gold old but silver fresh: a quality gate is failing (above).

## A source table was TRUNCATEd
TRUNCATE is not captured (`publish = 'insert, update, delete'`, `skipped.operations = t`): it has no
per-row events to merge. Re-sync that table:
1. Stop the pipeline.
2. Delete `s3a://lake/silver/<table>` (silver is rebuilt from events, nothing is lost upstream).
3. Trigger a Debezium incremental snapshot for the table (signal table) or re-create the connector
   with a new `slot.name`, then run `make pipeline`.

## Switching between continuous and scheduled mode
`make stream` (continuous) and the Airflow catch-up use the same checkpoints. While the stream runs,
it refreshes `s3a://lake/_locks/stream_heartbeat`; catch-up skips, and OPTIMIZE / rebuild refuse.
After stopping the stream, wait 2 minutes (heartbeat expiry) before running OPTIMIZE or a rebuild.

## Rebuild silver from bronze (backfill, or after a MERGE logic fix)
Stop the continuous stream, then trigger the `cdc_lakehouse_rebuild` DAG (or
`docker compose run --rm spark /app/jobs/maintenance.py rebuild-silver`). It drops silver, its
checkpoint and `quarantine/cdc_events`, and replays all of bronze. It is not retried automatically.

## Small files / slow reads
Each micro-batch writes small files. The `cdc_lakehouse_maintenance` DAG (or `make optimize`) runs
OPTIMIZE and VACUUM (7-day retention, so time travel works for a week).

## Integration test
`make integration` (stack and connector up): inserts a customer and two orders in Postgres,
updates one twice and deletes the other, runs the pipeline, and checks silver has the newest
values, the soft delete, no change on a re-run, and `verify` passing. Takes about 2-3 minutes.
