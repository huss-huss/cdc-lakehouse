# Runbook

Fuller version comes with the observability milestone. Known operations so far:

## A source table was TRUNCATEd
TRUNCATE is not captured (`publish = 'insert, update, delete'`, `skipped.operations = t`): it has no
per-row events to merge. Re-sync that table:
1. Stop the pipeline.
2. Delete `s3a://lake/silver/<table>` (silver is rebuilt from events, nothing is lost upstream).
3. Trigger a Debezium incremental snapshot for the table (signal table) or re-create the connector
   with a new `slot.name`, then run `make pipeline`.

## Silver and Postgres disagree
Run `make verify`. It prints per-table key counts and exits non-zero on mismatch.
