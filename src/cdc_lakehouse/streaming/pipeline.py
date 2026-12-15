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
from cdc_lakehouse.streaming.spark import build_spark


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
    args = p.parse_args(argv)

    s = Settings.from_env()
    spark = build_spark("cdc-pipeline", s)
    spark.sparkContext.setLogLevel("WARN")
    if args.once:
        if stream_is_running(spark, s):
            # Same checkpoints as the live stream: running both would corrupt them.
            print("continuous stream is running: nothing to catch up, skipping")
            return
        bronze.start(spark, s, once=True).awaitTermination()
        silver.start(spark, s, once=True).awaitTermination()
    else:
        if stream_is_running(spark, s):
            raise SystemExit("another continuous stream is already running")
        spark.streams.addListener(Heartbeat(spark, s))
        try:
            bronze.start(spark, s, once=False)
            silver.start(spark, s, once=False)
            spark.streams.awaitAnyTermination()
        finally:
            delete_heartbeat(spark, s)


if __name__ == "__main__":
    main()
