# Runbook

Fuller version comes with the observability milestone. Known operations so far:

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

## Silver and Postgres disagree
Run `make verify`. It prints per-table key counts and exits non-zero on mismatch.
