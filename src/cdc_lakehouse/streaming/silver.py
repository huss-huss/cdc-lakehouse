"""Silver: one clean, current-state Delta table per source table, kept in sync with MERGE.

For every micro-batch of bronze events, per table:
1. Parse the Debezium JSON with that table's schema; take `after` (or `before` for deletes).
2. Keep only the newest change per primary key in the batch (order by WAL position).
3. MERGE into silver. A row is only overwritten by a *newer* change, so replays and
   late / out-of-order events can never move a row backwards in time.
Deletes are soft (`_is_deleted = true`): the row and its WAL position stay, so a late, older
update for a deleted key is recognised as old and ignored instead of bringing the row back.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.streaming.query import StreamingQuery
from pyspark.sql.types import LongType, StringType, StructField, StructType

from cdc_lakehouse.config import Settings
from cdc_lakehouse.streaming.bronze import bronze_path
from cdc_lakehouse.streaming.spark import build_spark


@dataclass(frozen=True)
class TableSpec:
    name: str
    key: str
    # Column -> Spark SQL type. Debezium sends decimals and timestamps as strings; we cast them.
    columns: dict[str, str]


TABLES: tuple[TableSpec, ...] = (
    TableSpec(
        "customers",
        "id",
        {
            "id": "bigint",
            "email": "string",
            "full_name": "string",
            "country": "string",
            "created_at": "timestamp",
            "updated_at": "timestamp",
        },
    ),
    TableSpec(
        "orders",
        "id",
        {
            "id": "bigint",
            "customer_id": "bigint",
            "status": "string",
            "amount": "decimal(10,2)",
            "currency": "string",
            "created_at": "timestamp",
            "updated_at": "timestamp",
        },
    ),
    TableSpec(
        "payments",
        "id",
        {
            "id": "bigint",
            "order_id": "bigint",
            "amount": "decimal(10,2)",
            "method": "string",
            "created_at": "timestamp",
        },
    ),
)

META_COLS = ["_op", "_lsn", "_offset", "_source_ts", "_is_deleted", "_updated_in_lake_at"]


def silver_path(s: Settings, table: str) -> str:
    return f"{s.lake_root}/silver/{table}"


def _envelope_schema(spec: TableSpec) -> StructType:
    # Read every column as string (ids as long) and cast after: robust to JSON number/str quirks.
    row = StructType(
        [
            StructField(c, LongType() if t == "bigint" else StringType())
            for c, t in spec.columns.items()
        ]
    )
    return StructType(
        [
            StructField("op", StringType()),
            StructField("before", row),
            StructField("after", row),
        ]
    )


def latest_changes(bronze: DataFrame, spec: TableSpec) -> DataFrame:
    """Bronze events for one table -> newest typed change per key, with CDC metadata columns."""
    env = F.from_json("value", _envelope_schema(spec))
    parsed = (
        # No LSN = no way to order the change; such events are skipped (quarantined from M6).
        bronze.where(
            (F.col("table") == spec.name) & F.col("op").isNotNull() & F.col("lsn").isNotNull()
        )
        .withColumn("env", env)
        .withColumn(
            "row", F.when(F.col("op") == "d", F.col("env.before")).otherwise(F.col("env.after"))
        )
        .where(F.col("op").isin(*VALID_OPS) & F.col(f"row.{spec.key}").isNotNull())
    )
    typed: list[Column] = [F.col(f"row.{c}").cast(t).alias(c) for c, t in spec.columns.items()]
    newest_first = Window.partitionBy(spec.key).orderBy(
        F.col("_lsn").desc(), F.col("_offset").desc()
    )
    return (
        parsed.select(
            *typed,
            F.col("op").alias("_op"),
            F.col("lsn").alias("_lsn"),
            F.col("offset").alias("_offset"),
            F.timestamp_millis("source_ts_ms").alias("_source_ts"),
            (F.col("op") == "d").alias("_is_deleted"),
            F.current_timestamp().alias("_updated_in_lake_at"),
        )
        .withColumn("_rn", F.row_number().over(newest_first))
        .where("_rn = 1")
        .drop("_rn")
    )


# Source change is newer than the silver row: higher WAL position, offset breaks ties.
NEWER = "s._lsn > t._lsn OR (s._lsn = t._lsn AND s._offset > t._offset)"


def merge_changes(spark: SparkSession, changes: DataFrame, path: str, key: str) -> None:
    if not DeltaTable.isDeltaTable(spark, path):
        changes.write.format("delta").save(path)
        return
    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(changes.alias("s"), f"t.{key} = s.{key}")
        .withSchemaEvolution()  # a new source column is added to silver (no session config needed)
        .whenMatchedUpdateAll(condition=NEWER)
        .whenNotMatchedInsertAll()
        .execute()
    )


VALID_OPS = ("c", "u", "d", "r")


def bad_events(bronze: DataFrame) -> DataFrame:
    """Events silver cannot apply: no WAL position (can't be ordered) or an unknown op code."""
    return (
        bronze.where(F.col("op").isNotNull())
        .where(F.col("lsn").isNull() | ~F.col("op").isin(*VALID_OPS))
        .withColumn("_quarantined_at", F.current_timestamp())
    )


def upsert_batch(spark: SparkSession, s: Settings, batch: DataFrame, batch_id: int) -> None:
    cache = not s.databricks  # serverless has no DataFrame cache
    if cache:
        batch.persist()
    try:
        bad = bad_events(batch)
        if not bad.isEmpty():
            # txnAppId/txnVersion: Delta skips this append if batch_id was already written,
            # so a retried micro-batch can't quarantine the same events twice.
            (
                bad.write.format("delta")
                .mode("append")
                .option("txnAppId", "silver-quarantine")
                .option("txnVersion", batch_id)
                .save(s.table_path("quarantine", "cdc_events"))
            )
        for spec in TABLES:
            merge_changes(spark, latest_changes(batch, spec), silver_path(s, spec.name), spec.key)
    finally:
        if cache:
            batch.unpersist()


def start(spark: SparkSession, s: Settings, once: bool) -> StreamingQuery:
    """Start the bronze -> silver stream. once=True: process the backlog, then stop."""
    writer = (
        spark.readStream.format("delta")
        .load(bronze_path(s))
        .writeStream.foreachBatch(
            # df.sparkSession, not the outer `spark`: on Spark Connect (Databricks serverless)
            # this function runs in a separate server-side process.
            lambda df, batch_id: upsert_batch(df.sparkSession, s, df, batch_id)
        )
        .option("checkpointLocation", f"{s.lake_root}/_checkpoints/silver")
    )
    writer = (
        writer.trigger(availableNow=True) if once else writer.trigger(processingTime="10 seconds")
    )
    return writer.start()


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--once", action="store_true", help="process what is there, then stop")
    args = p.parse_args(argv)
    s = Settings.from_env()
    start(build_spark("silver", s), s, args.once).awaitTermination()


if __name__ == "__main__":
    main()
