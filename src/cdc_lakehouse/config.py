"""Runtime settings, read once from environment variables (see .env.example)."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, replace


def _required(env: Mapping[str, str], name: str) -> str:
    """Credentials have no default: they must come from the environment (.env locally)."""
    try:
        return env[name]
    except KeyError:
        raise SystemExit(
            f"{name} is not set: copy .env.example to .env (make up does it)"
        ) from None


def on_databricks(env: Mapping[str, str] | None = None) -> bool:
    """True inside a Databricks cluster or serverless job (the runtime sets this variable)."""
    return "DATABRICKS_RUNTIME_VERSION" in (os.environ if env is None else env)


@dataclass(frozen=True)
class Settings:
    """Three targets, same code:
    - local (default): SeaweedFS at S3_ENDPOINT with static keys, lake at s3a://<LAKE_BUCKET>.
    - AWS: S3_ENDPOINT="" -> S3A uses the default AWS credential chain (instance profile).
    - Databricks: the runtime owns storage; LAKE_ROOT (e.g. a Unity Catalog volume) is the lake.
    Secrets are only required where they are used.
    """

    pg_host: str
    pg_port: int
    pg_db: str
    pg_user: str
    pg_password: str
    kafka_bootstrap: str
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    s3_region: str
    lake_bucket: str
    lake_root: str
    databricks: bool = False

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        e = os.environ if env is None else env
        dbx = on_databricks(e)
        endpoint = "" if dbx else e.get("S3_ENDPOINT", "http://localhost:8333")
        static_keys = bool(endpoint)
        bucket = e.get("LAKE_BUCKET", "lake")
        return cls(
            pg_host=e.get("PG_HOST", "localhost"),
            pg_port=int(e.get("PG_PORT", "5433")),
            pg_db=e.get("PG_DB", "shop"),
            pg_user=e.get("PG_USER", "shop"),
            pg_password=e.get("PG_PASSWORD", "") if dbx else _required(e, "PG_PASSWORD"),
            kafka_bootstrap=e.get("KAFKA_BOOTSTRAP", "localhost:9092"),
            s3_endpoint=endpoint,
            s3_access_key=_required(e, "S3_ACCESS_KEY") if static_keys else "",
            s3_secret_key=_required(e, "S3_SECRET_KEY") if static_keys else "",
            s3_region=e.get("AWS_REGION", "us-east-1"),
            lake_bucket=bucket,
            # s3a:// is what Spark's Hadoop S3 client expects.
            lake_root=(e.get("LAKE_ROOT") or f"s3a://{bucket}").rstrip("/"),
            databricks=dbx,
        )

    def with_lake_root(self, root: str | None) -> Settings:
        """Override the lake location from a job argument (Databricks jobs can't set env vars)."""
        return replace(self, lake_root=root.rstrip("/")) if root else self

    def table_path(self, layer: str, name: str) -> str:
        """e.g. table_path("gold", "daily_revenue") -> s3a://lake/gold/daily_revenue"""
        return f"{self.lake_root}/{layer}/{name}"
