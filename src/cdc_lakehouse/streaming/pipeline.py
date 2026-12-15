"""Run bronze and silver in one Spark session.

--once: bronze catches up, then silver catches up, then exit (demo, tests, Airflow backfill).
default: both streams run continuously until stopped.
"""

from __future__ import annotations

import argparse
import time

from pyspark.sql import SparkSession
from pyspark.sql.streaming.listener import QueryProgressEvent, StreamingQueryListener

from cdc_lakehouse.config import Settings
from cdc_lakehouse.lake import delete_heartbeat, stream_is_running, write_heartbeat
from cdc_lakehouse.streaming import bronze, silver
from cdc_lakehouse.streaming.spark import build_spark, quiet


class Heartbeat(StreamingQueryListener):
    """Touch the heartbeat file (at most every 30 s) while the continuous streams are alive."""

    def __init__(self, spark: SparkSession, s: Settings) -> None:
        self._spark, self._s, self._last = spark, s, 0.0

    def onQueryStarted(self, event: object) -> None:
        write_heartbeat(self._spark, self._s)

    def onQueryProgress(self, event: QueryProgressEvent) -> None:
        now = time.time()
        if now - self._last > 30:
            write_heartbeat(self._spark, self._s)
            self._last = now

    def onQueryIdle(self, event: object) -> None:
        self.onQueryProgress(event)  # type: ignore[arg-type]

    def onQueryTerminated(self, event: object) -> None:
        pass


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--once", action="store_true")
    p.add_argument("--lake-root", help="override LAKE_ROOT (e.g. a Unity Catalog volume path)")
    p.add_argument("--source-dir", help="replay exported Kafka records from here instead of Kafka")
    args = p.parse_args(argv)

    s = Settings.from_env().with_lake_root(args.lake_root)
    spark = build_spark("cdc-pipeline", s)
    quiet(spark, "WARN")
    if s.databricks:
        # Serverless runs only availableNow streams; the job's max_concurrent_runs=1 replaces
        # the heartbeat guard (it needs the Hadoop JVM API, which Spark Connect doesn't expose).
        if not args.once:
            raise SystemExit("on Databricks run with --once (scheduled job, not a 24/7 stream)")
        bronze.start(spark, s, once=True, source_dir=args.source_dir).awaitTermination()
        silver.start(spark, s, once=True).awaitTermination()
    elif args.once:
        if stream_is_running(spark, s):
            # Same checkpoints as the live stream: running both would corrupt them.
            print("continuous stream is running: nothing to catch up, skipping")
            return
        bronze.start(spark, s, once=True, source_dir=args.source_dir).awaitTermination()
        silver.start(spark, s, once=True).awaitTermination()
    else:
        if stream_is_running(spark, s):
            raise SystemExit("another continuous stream is already running")
        spark.streams.addListener(Heartbeat(spark, s))
        try:
            bronze.start(spark, s, once=False, source_dir=args.source_dir)
            silver.start(spark, s, once=False)
            spark.streams.awaitAnyTermination()
        finally:
            delete_heartbeat(spark, s)


if __name__ == "__main__":
    main()
