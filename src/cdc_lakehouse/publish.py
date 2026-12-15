"""Databricks only: copy the gold Delta tables into Unity Catalog tables, so they can be queried
by name in the SQL editor and dashboards (Delta files in a volume can't be registered as tables)."""

from __future__ import annotations

import argparse

from cdc_lakehouse.config import Settings
from cdc_lakehouse.streaming.spark import build_spark

GOLD_TABLES = ("daily_revenue", "customer_ltv")


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--lake-root", required=True)
    p.add_argument("--schema", required=True, help="catalog.schema for the tables")
    args = p.parse_args(argv)
    s = Settings.from_env().with_lake_root(args.lake_root)
    spark = build_spark("publish", s)
    for name in GOLD_TABLES:
        df = spark.read.format("delta").load(s.table_path("gold", name))
        target = f"{args.schema}.gold_{name}"
        df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
        print(f"{target}: {df.count()} rows")


if __name__ == "__main__":
    main()
