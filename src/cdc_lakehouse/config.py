"""Runtime settings, read once from environment variables (see .env.example)."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass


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
            pg_password=e.get("PG_PASSWORD", "shop"),
            kafka_bootstrap=e.get("KAFKA_BOOTSTRAP", "localhost:9092"),
            s3_endpoint=e.get("S3_ENDPOINT", "http://localhost:8333"),
            s3_access_key=e.get("S3_ACCESS_KEY", "lakehouse"),
            s3_secret_key=e.get("S3_SECRET_KEY", "lakehouse-secret"),
            lake_bucket=e.get("LAKE_BUCKET", "lake"),
        )

    @property
    def lake_root(self) -> str:
        """Root URI of the lakehouse tables (s3a:// is what Spark's Hadoop S3 client expects)."""
        return f"s3a://{self.lake_bucket}"
