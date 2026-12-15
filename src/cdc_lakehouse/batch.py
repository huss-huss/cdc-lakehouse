"""Batch step after silver: quarantine bad rows, run GX gates, rebuild gold marts.

Order matters: gold is only overwritten when silver (valid rows) AND the new gold pass their GX
suites, so consumers never see a mart built from bad data. Exit code 1 = a gate failed.
Gold is fully rebuilt each run (small data, simple and idempotent; see README for incremental).

Run: spark-submit jobs/batch.py
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from cdc_lakehouse.config import Settings
from cdc_lakehouse.quality import gx_checks
from cdc_lakehouse.quality.rules import split_all
from cdc_lakehouse.streaming.silver import META_COLS, TABLES
from cdc_lakehouse.streaming.spark import build_spark, quiet

PAID = ("paid", "shipped", "delivered")


def live_silver(spark: SparkSession, s: Settings) -> dict[str, DataFrame]:
    """Current, not-deleted rows of each silver table, without CDC metadata columns."""
    return {
        t.name: spark.read.format("delta")
        .load(s.table_path("silver", t.name))
        .where("NOT _is_deleted")
        .drop(*META_COLS)
        for t in TABLES
    }


def daily_revenue(orders: DataFrame) -> DataFrame:
    is_paid = F.col("status").isin(*PAID)
    return (
        orders.groupBy(F.to_date("created_at").alias("order_date"), "currency")
        .agg(
            F.count("*").alias("orders"),
            F.sum(is_paid.cast("int")).alias("paid_orders"),
            F.sum((F.col("status") == "cancelled").cast("int")).alias("cancelled_orders"),
            F.coalesce(F.sum(F.when(is_paid, F.col("amount"))), F.lit(0)).alias("revenue"),
        )
        .withColumn(
            "avg_paid_order_value",
            F.when(F.col("paid_orders") > 0, F.round(F.col("revenue") / F.col("paid_orders"), 2)),
        )
    )


def customer_ltv(customers: DataFrame, orders: DataFrame) -> DataFrame:
    """Per customer and currency (amounts in different currencies are never summed together)."""
    is_paid = F.col("status").isin(*PAID)
    per_customer = orders.groupBy("customer_id", "currency").agg(
        F.count("*").alias("orders"),
        F.coalesce(F.sum(F.when(is_paid, F.col("amount"))), F.lit(0)).alias("lifetime_value"),
        F.min("created_at").alias("first_order_at"),
        F.max("created_at").alias("last_order_at"),
    )
    return per_customer.join(
        customers.select(F.col("id").alias("customer_id"), "country"), "customer_id", "inner"
    )


def run(spark: SparkSession, s: Settings) -> bool:
    run_at = datetime.now(UTC)
    valid, invalid = split_all(live_silver(spark, s))
    for name, bad in invalid.items():
        # Current set of bad rows (overwrite): fixing the source row removes it on the next run.
        bad.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            s.table_path("quarantine", name)
        )

    results = [gx_checks.validate(f"silver_{n}", df) for n, df in valid.items()]
    gold = {
        "daily_revenue": daily_revenue(valid["orders"]),
        "customer_ltv": customer_ltv(valid["customers"], valid["orders"]),
    }
    silver_ok = all(r.success for r in results)
    if silver_ok:
        for name, df in gold.items():
            if not s.databricks:  # serverless has no DataFrame cache
                df.cache()
            results.append(gx_checks.validate(f"gold_{name}", df))
    ok = silver_ok and all(r.success for r in results)
    if ok:
        for name, df in gold.items():
            df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
                s.table_path("gold", name)
            )

    report = spark.createDataFrame(
        [(run_at, r.suite, r.success, r.evaluated, list(r.failed)) for r in results],
        "run_at timestamp, suite string, success boolean, evaluated int, failed array<string>",
    )
    report.write.format("delta").mode("append").save(s.table_path("meta", "quality_results"))
    for r in results:
        print(
            f"{'PASS' if r.success else 'FAIL'} {r.suite:<20} {r.evaluated} checks {list(r.failed)}"
        )
    for name, bad in invalid.items():
        print(f"quarantine/{name}: {bad.count()} rows")
    print("gold refreshed" if ok else "gold NOT refreshed: a quality gate failed")
    return ok


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Quarantine bad rows, GX gates, rebuild gold.")
    p.add_argument("--lake-root", help="override LAKE_ROOT (e.g. a Unity Catalog volume path)")
    args = p.parse_args(argv)
    s = Settings.from_env().with_lake_root(args.lake_root)
    spark = build_spark("batch", s)
    quiet(spark, "ERROR")
    if not run(spark, s):
        # Exit only on failure: Databricks treats any SystemExit, even 0, as a failed task.
        sys.exit(1)


if __name__ == "__main__":
    main()
