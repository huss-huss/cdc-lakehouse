"""Export the Kafka records (from bronze, a lossless copy) as JSON lines for a Databricks replay.

Databricks Free Edition can't reach the laptop's Kafka, so the bundle's job reads these files
instead (bronze.read_source with --source-dir). Same columns as the Kafka source.
"""

from __future__ import annotations

import argparse

from pyspark.sql import functions as F

from cdc_lakehouse.config import Settings
from cdc_lakehouse.streaming.bronze import bronze_path
from cdc_lakehouse.streaming.spark import build_spark, quiet


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("out_dir", help="local folder for the JSON files (replaced)")
    args = p.parse_args(argv)
    s = Settings.from_env()
    spark = build_spark("export", s)
    quiet(spark)
    records = (
        spark.read.format("delta")
        .load(bronze_path(s))
        .select(
            "key", "value", "topic", "partition", "offset", F.col("kafka_ts").alias("timestamp")
        )
        .orderBy("topic", "partition", "offset")
    )
    records.coalesce(1).write.mode("overwrite").json(f"file://{args.out_dir}")
    print(f"exported {records.count()} records to {args.out_dir}")


if __name__ == "__main__":
    main()
