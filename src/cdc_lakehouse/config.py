"""Runtime settings, read once from environment variables (see .env.example)."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass


def _required(env: Mapping[str, str], name: str) -> str:
    """Credentials have no default: they must come from the environment (.env locally)."""
    try:
        return env[name]
    except KeyError:
        raise SystemExit(
            f"{name} is not set: copy .env.example to .env (make up does it)"
        ) from None


@dataclass(frozen=True)
class Settings:
    pg_host: str
    pg_port: int
    pg_db: str
    pg_user: str
    pg_password: str
    kafka_bootstrap: str
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    lake_bucket: str

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        e = os.environ if env is None else env
        return cls(
            pg_host=e.get("PG_HOST", "localhost"),
            pg_port=int(e.get("PG_PORT", "5433")),
            pg_db=e.get("PG_DB", "shop"),
            pg_user=e.get("PG_USER", "shop"),
            pg_password=_required(e, "PG_PASSWORD"),
            kafka_bootstrap=e.get("KAFKA_BOOTSTRAP", "localhost:9092"),
            s3_endpoint=e.get("S3_ENDPOINT", "http://localhost:8333"),
            s3_access_key=_required(e, "S3_ACCESS_KEY"),
            s3_secret_key=_required(e, "S3_SECRET_KEY"),
            lake_bucket=e.get("LAKE_BUCKET", "lake"),
        )

    @property
    def lake_root(self) -> str:
        """Root URI of the lakehouse tables (s3a:// is what Spark's Hadoop S3 client expects)."""
        return f"s3a://{self.lake_bucket}"

    def table_path(self, layer: str, name: str) -> str:
        """e.g. table_path("gold", "daily_revenue") -> s3a://lake/gold/daily_revenue"""
        return f"{self.lake_root}/{layer}/{name}"
