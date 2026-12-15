"""Airflow DAGs for the batch side of the lakehouse.

Every task runs one Spark job in the project's Spark image (DockerOperator), so Airflow only
orchestrates: no Spark or project code is installed in the Airflow image. On AWS the same tasks map
to EMR Serverless or Databricks job operators.

  cdc_lakehouse_hourly       catch up bronze/silver -> quarantine + GX gates + gold
  cdc_lakehouse_maintenance  OPTIMIZE (compaction) -> VACUUM, daily
  cdc_lakehouse_rebuild      manual: replay silver from bronze -> quality + gold (backfill)

All Spark tasks share the `lake_writer` pool (1 slot): only one job writes the lake at a time.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import DAG

IMAGE = os.environ.get("LAKE_IMAGE", "cdc-lakehouse-spark:local")
NETWORK = os.environ.get("LAKE_NETWORK", "cdc-lakehouse_default")
DOCKER_URL = os.environ.get("LAKE_DOCKER_URL", "tcp://docker-proxy:2375")

# Endpoints are not secret: shown in the UI. Credentials go in private_environment (never rendered).
PUBLIC_ENV = {
    "KAFKA_BOOTSTRAP": "kafka:19092",
    "S3_ENDPOINT": "http://seaweedfs:8333",
    "LAKE_BUCKET": os.environ.get("LAKE_BUCKET", "lake"),
    "PG_HOST": "postgres",
    "PG_PORT": "5432",
}
SECRET_KEYS = ("PG_PASSWORD", "S3_ACCESS_KEY", "S3_SECRET_KEY")

DEFAULT_ARGS = {
    "owner": "data-eng",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),
}


def spark_job(task_id: str, job: str, *args: str, **overrides: object) -> DockerOperator:
    return DockerOperator(
        task_id=task_id,
        image=IMAGE,
        command=[
            "spark-submit",
            "--master",
            "local[2]",
            "--driver-memory",
            "1g",
            f"/app/jobs/{job}.py",
            *args,
        ],
        docker_url=DOCKER_URL,
        network_mode=NETWORK,
        environment=PUBLIC_ENV,
        private_environment={k: os.environ[k] for k in SECRET_KEYS if k in os.environ},
        auto_remove="success",
        mount_tmp_dir=False,
        mem_limit="2g",
        pool="lake_writer",
        **overrides,
    )


with DAG(
    dag_id="cdc_lakehouse_hourly",
    description="Catch up CDC streams, then quarantine, quality gates and gold marts",
    schedule="@hourly",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["cdc", "lakehouse"],
):
    # If the continuous stream (make stream) is running, catch-up sees its heartbeat and skips.
    catch_up = spark_job("catch_up_bronze_silver", "pipeline", "--once")
    quality_gold = spark_job("quality_gates_and_gold", "batch")
    # Health snapshot, even when catch-up failed; fails (alerts) if Kafka lag is high.
    # A sibling of the gates, not after them: a failed gate must still fail the DAG run.
    metrics = spark_job("metrics", "metrics", "--max-lag", "10000", trigger_rule="all_done")
    catch_up >> [quality_gold, metrics]

with DAG(
    dag_id="cdc_lakehouse_maintenance",
    description="Compact small files and remove unreferenced ones",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["lakehouse", "maintenance"],
):
    spark_job("optimize", "maintenance", "optimize") >> spark_job("vacuum", "maintenance", "vacuum")

with DAG(
    dag_id="cdc_lakehouse_rebuild",
    description="Backfill: rebuild silver from bronze, then quality + gold",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["lakehouse", "backfill"],
):
    # Destructive (drops silver first): never retry automatically; a full replay can be long.
    rebuild = spark_job(
        "rebuild_silver",
        "maintenance",
        "rebuild-silver",
        retries=0,
        execution_timeout=timedelta(hours=3),
    )
    rebuild >> spark_job("quality_gates_and_gold", "batch")
