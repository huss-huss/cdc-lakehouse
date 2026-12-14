"""Run bronze and silver in one Spark session.

--once: bronze catches up, then silver catches up, then exit (demo, tests, Airflow backfill).
default: both streams run continuously until stopped.
"""

from __future__ import annotations

import argparse

from cdc_lakehouse.config import Settings
from cdc_lakehouse.streaming import bronze, silver
from cdc_lakehouse.streaming.spark import build_spark


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--once", action="store_true")
    args = p.parse_args(argv)

    s = Settings.from_env()
    spark = build_spark("cdc-pipeline", s)
    spark.sparkContext.setLogLevel("WARN")
    if args.once:
        bronze.start(spark, s, once=True).awaitTermination()
        silver.start(spark, s, once=True).awaitTermination()
    else:
        bronze.start(spark, s, once=False)
        silver.start(spark, s, once=False)
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
