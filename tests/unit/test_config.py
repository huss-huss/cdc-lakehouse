from cdc_lakehouse.config import Settings


def test_defaults_when_env_empty() -> None:
    s = Settings.from_env({})
    assert s.pg_port == 5432
    assert s.lake_root == "s3a://lake"


def test_env_overrides() -> None:
    s = Settings.from_env({"PG_PORT": "6543", "LAKE_BUCKET": "demo"})
    assert s.pg_port == 6543
    assert s.lake_root == "s3a://demo"
