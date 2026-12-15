"""Bronze: copy every Debezium event from Kafka into one append-only Delta table, unchanged.

The raw JSON is kept as a string (schema-on-read), so a new source column can never break this
job. A few envelope fields are pulled out for partitioning, ordering and debugging.
Exactly-once: the Delta sink commits each micro-batch together with its Kafka offsets in the
checkpoint, so a restart neither loses nor duplicates rows.
"""

from __future__ import annotations

import argparse

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.query import StreamingQuery

from cdc_lakehouse.config import Settings
from cdc_lakehouse.streaming.spark import build_spark

TOPIC_PATTERN = r"shop\.public\..*"


def bronze_path(s: Settings) -> str:
    return f"{s.lake_root}/bronze/cdc_events"


def parse_envelope(kafka_df: DataFrame) -> DataFrame:
    """Kafka rows (key/value bytes + metadata) -> bronze rows."""
    value = F.col("value").cast("string")
    return kafka_df.select(
        F.element_at(F.split("topic", r"\."), -1).alias("table"),
        "topic",
        "partition",
        "offset",
        F.col("timestamp").alias("kafka_ts"),
        F.col("key").cast("string").alias("key"),
        value.alias("value"),
        F.get_json_object(value, "$.op").alias("op"),
        F.get_json_object(value, "$.source.lsn").cast("long").alias("lsn"),
        # source.ts_ms = commit time in Postgres; top-level ts_ms = when Debezium processed it.
        F.get_json_object(value, "$.source.ts_ms").cast("long").alias("source_ts_ms"),
        F.get_json_object(value, "$.ts_ms").cast("long").alias("debezium_ts_ms"),
        F.current_timestamp().alias("ingested_at"),
    )


KAFKA_SCHEMA = (
    "key binary, value binary, topic string, partition int, offset long, timestamp timestamp"
)


def ensure_bronze_table(spark: SparkSession, s: Settings) -> None:
    """Create the (empty) bronze table if missing, so silver can start before any event arrives."""
    if not DeltaTable.isDeltaTable(spark, bronze_path(s)):
        empty = parse_envelope(spark.createDataFrame([], KAFKA_SCHEMA))
        empty.write.format("delta").partitionBy("table").mode("append").save(bronze_path(s))


# Kafka records exported as JSON lines (export_records.py), same columns as the Kafka source.
EXPORT_SCHEMA = (
    "key string, value string, topic string, partition int, offset long, timestamp timestamp"
)


def read_source(spark: SparkSession, s: Settings, source_dir: str | None) -> DataFrame:
    """Kafka by default. source_dir: replay exported Kafka records from JSON files instead
    (Databricks can't reach the laptop's Kafka). New files are picked up on the next run."""
    if source_dir:
        return spark.readStream.schema(EXPORT_SCHEMA).json(source_dir)
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", s.kafka_bootstrap)
        .option("subscribePattern", TOPIC_PATTERN)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 50_000)
        .load()
    )


def start(
    spark: SparkSession, s: Settings, once: bool, source_dir: str | None = None
) -> StreamingQuery:
    """Start the source -> bronze stream. once=True: process the backlog, then stop."""
    ensure_bronze_table(spark, s)
    raw = read_source(spark, s, source_dir)
    writer = (
        parse_envelope(raw)
        .writeStream.format("delta")
        .option("checkpointLocation", f"{s.lake_root}/_checkpoints/bronze")
        .partitionBy("table")
    )
    writer = (
        writer.trigger(availableNow=True) if once else writer.trigger(processingTime="10 seconds")
    )
    return writer.start(bronze_path(s))


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--once", action="store_true", help="process what is there, then stop")
    args = p.parse_args(argv)
    s = Settings.from_env()
    start(build_spark("bronze", s), s, args.once).awaitTermination()


if __name__ == "__main__":
    main()
