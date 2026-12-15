"""Pipeline health in one run: consumer lag, row counts per table, freshness.

- Kafka lag: newest offset per partition (Kafka) minus the offset the bronze stream has committed
  (its checkpoint). Spark does not commit offsets to a Kafka consumer group, so the checkpoint is
  the only truth.
- Silver lag: bronze Delta versions the silver stream has not processed yet.
- Counts and freshness: rows per lake table, age of the last Delta commit, age of the newest
  source change (bronze/silver).

Printed as a table and appended to meta/pipeline_metrics (one row per metric, for trends).
Exit code 1 if --max-lag is given and Kafka lag is above it.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from cdc_lakehouse.config import Settings
from cdc_lakehouse.lake import hadoop_fs, lake_tables
from cdc_lakehouse.streaming.bronze import TOPIC_PATTERN, bronze_path
from cdc_lakehouse.streaming.spark import build_spark

DELTA_END_INDEX = 2**63 - 1 - 100  # Delta's marker for "whole version processed"
Offsets = dict[str, dict[int, int]]  # topic -> partition -> offset


@dataclass(frozen=True)
class Metric:
    name: str  # e.g. rows, kafka_lag
    subject: str  # table or topic
    value: float


# ---- pure helpers (unit tested) ----


def last_source_offsets(checkpoint_offset_file: str) -> str:
    """A Spark checkpoint offsets/<batch> file is: "v1", batch metadata JSON, one JSON per source.
    This pipeline has one source per query, so the source's offset is the last line."""
    lines = [ln for ln in checkpoint_offset_file.splitlines() if ln.strip()]
    if len(lines) < 3 or not lines[0].startswith("v"):
        raise ValueError("not a Spark checkpoint offsets file")
    return lines[-1]


def parse_kafka_offsets(source_json: str) -> Offsets:
    """{"shop.public.orders": {"0": 42}} -> {"shop.public.orders": {0: 42}}"""
    raw: dict[str, dict[str, int]] = json.loads(source_json)
    return {topic: {int(p): int(o) for p, o in parts.items()} for topic, parts in raw.items()}


def kafka_lag(end: Offsets, committed: Offsets) -> dict[str, int]:
    """Unread messages per topic. A partition the stream has not seen yet counts in full."""
    return {
        topic: sum(max(0, off - committed.get(topic, {}).get(p, 0)) for p, off in parts.items())
        for topic, parts in end.items()
    }


def delta_versions_behind(latest_version: int, delta_source_json: str) -> int:
    """Delta source offset {"reservoirVersion": v, "index": i}. i = -1: versions before v are done.
    i = END_INDEX (huge): v is done too. Anything else: v is half read, so it still counts."""
    off = json.loads(delta_source_json)
    version, index = int(off["reservoirVersion"]), int(off["index"])
    done_through = version if index >= DELTA_END_INDEX else version - 1
    return max(0, latest_version - done_through)


# ---- lake / Kafka access ----


def _read_text(spark: SparkSession, uri: str) -> str:
    return "\n".join(r.value for r in spark.read.text(uri).collect())


def last_committed_offsets(spark: SparkSession, checkpoint: str) -> str | None:
    """Source offset JSON of the newest batch the query finished (commits/<n>), or None."""
    fs, path_cls = hadoop_fs(spark, checkpoint)
    commits = path_cls(f"{checkpoint}/commits")
    if not fs.exists(commits):
        return None
    batches = [int(n) for st in fs.listStatus(commits) if (n := st.getPath().getName()).isdigit()]
    if not batches:
        return None
    return last_source_offsets(_read_text(spark, f"{checkpoint}/offsets/{max(batches)}"))


def kafka_end_offsets(spark: SparkSession, bootstrap: str, pattern: str) -> Offsets:
    """Newest offsets per partition, using the Kafka Java client Spark already ships with."""
    jvm = spark._jvm
    assert jvm is not None
    props = jvm.java.util.Properties()
    props.put("bootstrap.servers", bootstrap)
    deser = "org.apache.kafka.common.serialization.ByteArrayDeserializer"
    props.put("key.deserializer", deser)
    props.put("value.deserializer", deser)
    consumer = jvm.org.apache.kafka.clients.consumer.KafkaConsumer(props)
    try:
        topics = consumer.listTopics()
        parts = [
            jvm.org.apache.kafka.common.TopicPartition(topic, info.partition())
            for topic in topics.keySet()
            if re.fullmatch(pattern, topic)
            for info in topics.get(topic)
        ]
        out: Offsets = {}
        ends = consumer.endOffsets(parts)
        for tp in ends.keySet():
            out.setdefault(tp.topic(), {})[tp.partition()] = int(ends.get(tp))
        return out
    finally:
        consumer.close()


def collect(spark: SparkSession, s: Settings) -> list[Metric]:
    now = time.time()
    out: list[Metric] = []

    committed_json = last_committed_offsets(spark, f"{s.lake_root}/_checkpoints/bronze")
    committed = parse_kafka_offsets(committed_json) if committed_json else {}
    for topic, lag in sorted(
        kafka_lag(kafka_end_offsets(spark, s.kafka_bootstrap, TOPIC_PATTERN), committed).items()
    ):
        out.append(Metric("kafka_lag", topic, lag))

    silver_json = last_committed_offsets(spark, f"{s.lake_root}/_checkpoints/silver")
    if silver_json and DeltaTable.isDeltaTable(spark, bronze_path(s)):
        latest = DeltaTable.forPath(spark, bronze_path(s)).history(1).first()
        assert latest is not None
        out.append(
            Metric(
                "silver_versions_behind",
                "bronze",
                delta_versions_behind(int(latest["version"]), silver_json),
            )
        )

    for name, path in sorted(lake_tables(spark, s).items()):
        if name == "meta_pipeline_metrics":
            continue
        df = spark.read.format("delta").load(path)
        out.append(Metric("rows", name, df.count()))
        last = DeltaTable.forPath(spark, path).history(1).first()
        assert last is not None
        out.append(Metric("last_commit_age_s", name, round(now - last["timestamp"].timestamp())))
        ts_col = {"bronze": "kafka_ts", "silver": "_source_ts"}.get(name.split("_", 1)[0])
        if ts_col:
            newest = df.agg(F.max(ts_col)).first()
            if newest is not None and newest[0] is not None:
                out.append(Metric("newest_change_age_s", name, round(now - newest[0].timestamp())))
        if name.startswith("silver_"):
            out.append(Metric("rows_live", name, df.where("NOT _is_deleted").count()))
    return out


def save(spark: SparkSession, s: Settings, metrics: list[Metric]) -> None:
    run_ts = datetime.now(UTC)
    rows = [(run_ts, m.name, m.subject, float(m.value)) for m in metrics]
    df = spark.createDataFrame(
        rows, "run_ts timestamp, metric string, subject string, value double"
    )
    df.write.format("delta").mode("append").save(s.table_path("meta", "pipeline_metrics"))


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--max-lag", type=int, help="exit 1 if total Kafka lag is above this")
    p.add_argument("--no-save", action="store_true", help="print only, do not write the lake")
    args = p.parse_args(argv)

    s = Settings.from_env()
    spark = build_spark("metrics", s)
    spark.sparkContext.setLogLevel("ERROR")
    metrics = collect(spark, s)
    for m in metrics:
        print(f"{m.name:<22} {m.subject:<26} {m.value:>12,.0f}")
    if not args.no_save:
        save(spark, s, metrics)
    total_lag = sum(m.value for m in metrics if m.name == "kafka_lag")
    if args.max_lag is not None and total_lag > args.max_lag:
        print(f"ALERT: Kafka lag {total_lag:,.0f} > {args.max_lag:,}")
        sys.exit(1)
