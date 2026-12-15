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


def test_aws_mode_needs_no_static_keys() -> None:
    s = Settings.from_env({"PG_PASSWORD": "pw", "S3_ENDPOINT": "", "AWS_REGION": "eu-west-1"})
    assert (s.s3_endpoint, s.s3_access_key, s.s3_region) == ("", "", "eu-west-1")


def test_databricks_mode_uses_lake_root_and_no_secrets() -> None:
    env = {"DATABRICKS_RUNTIME_VERSION": "client.4", "LAKE_ROOT": "/Volumes/w/cdc/lake/"}
    s = Settings.from_env(env)
    assert s.databricks
    assert s.table_path("silver", "orders") == "/Volumes/w/cdc/lake/silver/orders"
