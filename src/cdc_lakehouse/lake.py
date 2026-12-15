"""Find and manage Delta tables in the lake (thin wrapper over the Hadoop FileSystem API)."""

from __future__ import annotations

import time
from typing import Any

from pyspark.sql import SparkSession

from cdc_lakehouse.config import Settings

LAYERS = ("bronze", "silver", "gold", "quarantine", "meta")


def hadoop_fs(spark: SparkSession, uri: str) -> tuple[Any, Any]:
    jvm = spark._jvm
    assert jvm is not None
    path_cls = jvm.org.apache.hadoop.fs.Path
    return path_cls(uri).getFileSystem(spark._jsc.hadoopConfiguration()), path_cls


def lake_tables(spark: SparkSession, s: Settings) -> dict[str, str]:
    """{"silver_orders": "s3a://lake/silver/orders", ...} for every table that exists."""
    fs, path_cls = hadoop_fs(spark, s.lake_root)
    out: dict[str, str] = {}
    for layer in LAYERS:
        layer_path = path_cls(f"{s.lake_root}/{layer}")
        if fs.exists(layer_path):
            for st in fs.listStatus(layer_path):
                name = st.getPath().getName()
                # Only real Delta tables: skip stray files and half-written folders.
                if fs.exists(path_cls(f"{s.table_path(layer, name)}/_delta_log")):
                    out[f"{layer}_{name}"] = s.table_path(layer, name)
    return out


def delete_path(spark: SparkSession, uri: str) -> None:
    fs, path_cls = hadoop_fs(spark, uri)
    fs.delete(path_cls(uri), True)


# The continuous stream (pipeline.py without --once) touches this file on every progress event.
# Batch jobs that must not overlap with it (catch-up, OPTIMIZE, rebuild) check its age first.
HEARTBEAT_MAX_AGE_S = 120


def heartbeat_path(s: Settings) -> str:
    return f"{s.lake_root}/_locks/stream_heartbeat"


def write_heartbeat(spark: SparkSession, s: Settings) -> None:
    fs, path_cls = hadoop_fs(spark, s.lake_root)
    out = fs.create(path_cls(heartbeat_path(s)), True)
    out.write(str(int(time.time())).encode())
    out.close()


def stream_is_running(spark: SparkSession, s: Settings) -> bool:
    fs, path_cls = hadoop_fs(spark, s.lake_root)
    p = path_cls(heartbeat_path(s))
    if not fs.exists(p):
        return False
    age_s = time.time() - fs.getFileStatus(p).getModificationTime() / 1000
    return bool(age_s < HEARTBEAT_MAX_AGE_S)


def require_stream_stopped(spark: SparkSession, s: Settings, what: str) -> None:
    if stream_is_running(spark, s):
        raise SystemExit(f"{what}: the continuous stream is running; stop it first (make stream)")


def delete_heartbeat(spark: SparkSession, s: Settings) -> None:
    delete_path(spark, heartbeat_path(s))
