import pytest

from cdc_lakehouse.config import Settings

SECRETS = {"PG_PASSWORD": "pw", "S3_ACCESS_KEY": "ak", "S3_SECRET_KEY": "sk"}


def test_defaults_for_non_secrets() -> None:
    s = Settings.from_env(SECRETS)
    assert s.pg_port == 5433
    assert s.lake_root == "s3a://lake"
    assert s.s3_secret_key == "sk"


def test_env_overrides() -> None:
    s = Settings.from_env({**SECRETS, "PG_PORT": "6543", "LAKE_BUCKET": "demo"})
    assert s.pg_port == 6543
    assert s.lake_root == "s3a://demo"


def test_missing_secret_fails_clearly() -> None:
    with pytest.raises(SystemExit, match="S3_SECRET_KEY"):
        Settings.from_env({"PG_PASSWORD": "pw", "S3_ACCESS_KEY": "ak"})
