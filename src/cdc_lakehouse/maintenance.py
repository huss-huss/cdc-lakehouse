"""Lake housekeeping, run by Airflow.

optimize        compact small files (streaming writes many) in every Delta table
vacuum          delete data files no longer referenced, older than the retention window
rebuild-silver  drop silver + its checkpoint and replay it from bronze (bronze keeps every event,
                so silver can always be rebuilt, e.g. after a bug fix in the MERGE logic)
"""

from __future__ import annotations

import argparse

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from cdc_lakehouse.config import Settings
from cdc_lakehouse.lake import delete_path, lake_tables, require_stream_stopped
from cdc_lakehouse.streaming import silver
from cdc_lakehouse.streaming.spark import build_spark

RETENTION_HOURS = 168  # 7 days: time travel / rollback window, and safe for slow readers


def optimize(spark: SparkSession, s: Settings) -> None:
    # Compaction rewrites files a concurrent streaming MERGE may have read -> conflict.
    require_stream_stopped(spark, s, "optimize")
    for name, path in lake_tables(spark, s).items():
        metrics = DeltaTable.forPath(spark, path).optimize().executeCompaction().collect()[0]
        print(f"optimize {name}: {metrics['metrics']['numFilesRemoved']} files compacted")


def vacuum(spark: SparkSession, s: Settings, hours: int = RETENTION_HOURS) -> None:
    for name, path in lake_tables(spark, s).items():
        DeltaTable.forPath(spark, path).vacuum(hours)
        print(f"vacuum {name}: done (retention {hours}h)")


def rebuild_silver(spark: SparkSession, s: Settings) -> None:
    require_stream_stopped(spark, s, "rebuild-silver")
    for spec in silver.TABLES:
        delete_path(spark, silver.silver_path(s, spec.name))
    delete_path(spark, f"{s.lake_root}/_checkpoints/silver")
    # Batch ids restart at 0 with the new checkpoint, so the old idempotency record
    # (txnAppId/txnVersion) in this table would skip new appends. Replay re-fills it.
    delete_path(spark, s.table_path("quarantine", "cdc_events"))
    silver.start(spark, s, once=True).awaitTermination()
    print("silver rebuilt from bronze")


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("command", choices=["optimize", "vacuum", "rebuild-silver"])
    args = p.parse_args(argv)
    s = Settings.from_env()
    spark = build_spark(f"maintenance-{args.command}", s)
    spark.sparkContext.setLogLevel("ERROR")
    {"optimize": optimize, "vacuum": vacuum, "rebuild-silver": rebuild_silver}[args.command](
        spark, s
    )


if __name__ == "__main__":
    main()
