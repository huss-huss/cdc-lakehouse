"""SparkSession factory: Delta Lake + S3A (any S3-compatible store) settings in one place."""

from __future__ import annotations

import contextlib

from pyspark.sql import SparkSession

from cdc_lakehouse.config import Settings


def build_spark(app_name: str, s: Settings) -> SparkSession:
    if s.databricks:
        # The runtime already has Delta and storage access (Unity Catalog). Only set what
        # serverless allows (session time zone is on its supported-config list).
        spark = SparkSession.builder.getOrCreate()
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        return spark

    b = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.endpoint.region", s.s3_region)
    )
    if s.s3_endpoint:
        # S3-compatible store (SeaweedFS locally): fixed endpoint, static keys, path-style URLs.
        b = (
            b.config("spark.hadoop.fs.s3a.endpoint", s.s3_endpoint)
            .config("spark.hadoop.fs.s3a.access.key", s.s3_access_key)
            .config("spark.hadoop.fs.s3a.secret.key", s.s3_secret_key)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
        )
    # else: real AWS S3, credentials from the default chain (instance profile / env / SSO).
    return b.getOrCreate()


def quiet(spark: SparkSession, level: str = "ERROR") -> None:
    """Set the JVM log level. No-op on Spark Connect (Databricks serverless has no SparkContext)."""
    with contextlib.suppress(Exception):  # Connect raises a version-specific error type
        spark.sparkContext.setLogLevel(level)
