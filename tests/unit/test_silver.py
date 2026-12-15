import json
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from cdc_lakehouse.streaming.silver import TABLES, latest_changes, merge_changes

ORDERS = next(t for t in TABLES if t.name == "orders")
BRONZE_SCHEMA = "table string, op string, lsn long, offset long, source_ts_ms long, value string"


def order(oid: int, status: str, amount: str = "10.50") -> dict[str, Any]:
    return {
        "id": oid,
        "customer_id": 1,
        "status": status,
        "amount": amount,
        "currency": "EUR",
        "created_at": "2026-12-14T10:00:00Z",
        "updated_at": "2026-12-14T10:00:00Z",
    }


def event(op: str, lsn: int, offset: int, row: dict[str, Any]) -> tuple[Any, ...]:
    before, after = (row, None) if op == "d" else (None, row)
    value = json.dumps({"op": op, "before": before, "after": after})
    return ("orders", op, lsn, offset, 1_700_000_000_000, value)


def bronze(spark: SparkSession, *events: tuple[Any, ...]) -> DataFrame:
    return spark.createDataFrame(list(events), BRONZE_SCHEMA)


def current(spark: SparkSession, path: str) -> dict[int, tuple[str, bool]]:
    rows = spark.read.format("delta").load(path).collect()
    return {r["id"]: (r["status"], r["_is_deleted"]) for r in rows}


def test_latest_change_per_key_with_types(spark: SparkSession) -> None:
    df = latest_changes(
        bronze(
            spark,
            event("c", 100, 0, order(1, "pending")),
            event("u", 200, 1, order(1, "paid", "12.00")),
            event("c", 150, 2, order(2, "pending")),
        ),
        ORDERS,
    )
    rows = {r["id"]: r for r in df.collect()}
    assert set(rows) == {1, 2}
    assert rows[1]["status"] == "paid"
    assert str(rows[1]["amount"]) == "12.00"
    assert rows[1]["created_at"].year == 2026


def test_events_without_lsn_are_skipped(spark: SparkSession) -> None:
    df = latest_changes(
        bronze(
            spark, ("orders", "u", None, 0, 1, json.dumps({"op": "u", "after": order(1, "paid")}))
        ),
        ORDERS,
    )
    assert df.count() == 0


def test_delete_uses_before_image(spark: SparkSession) -> None:
    df = latest_changes(bronze(spark, event("d", 300, 0, order(5, "delivered"))), ORDERS)
    r = df.collect()[0]
    assert (r["id"], r["status"], r["_is_deleted"]) == (5, "delivered", True)


def test_merge_ignores_older_late_events(spark: SparkSession, tmp_path: Path) -> None:
    path = str(tmp_path / "orders")
    batches = [
        [event("c", 100, 0, order(1, "pending")), event("c", 110, 1, order(2, "pending"))],
        # newest change for order 1 arrives first ...
        [event("u", 300, 3, order(1, "shipped"))],
        # ... then an older one, late. It must not win.
        [event("u", 200, 2, order(1, "paid"))],
    ]
    for b in batches:
        merge_changes(spark, latest_changes(bronze(spark, *b), ORDERS), path, "id")
    assert current(spark, path) == {1: ("shipped", False), 2: ("pending", False)}


def test_soft_delete_then_late_update_stays_deleted(spark: SparkSession, tmp_path: Path) -> None:
    path = str(tmp_path / "orders")
    for b in (
        [event("c", 100, 0, order(1, "delivered"))],
        [event("d", 300, 2, order(1, "delivered"))],
        [event("u", 200, 1, order(1, "shipped"))],  # late, older than the delete
    ):
        merge_changes(spark, latest_changes(bronze(spark, *b), ORDERS), path, "id")
    assert current(spark, path) == {1: ("delivered", True)}


def test_replaying_a_batch_is_idempotent(spark: SparkSession, tmp_path: Path) -> None:
    path = str(tmp_path / "orders")
    b = [event("c", 100, 0, order(1, "pending")), event("u", 200, 1, order(1, "paid"))]
    for _ in range(2):
        merge_changes(spark, latest_changes(bronze(spark, *b), ORDERS), path, "id")
    df = spark.read.format("delta").load(path)
    assert df.count() == 1
    assert current(spark, path) == {1: ("paid", False)}


def test_bad_events_are_split_out(spark: SparkSession) -> None:
    from cdc_lakehouse.streaming.silver import bad_events

    df = bronze(
        spark,
        event("u", 100, 0, order(1, "paid")),
        ("orders", "u", None, 1, 1, "{}"),  # no LSN
        ("orders", "x", 200, 2, 1, "{}"),  # unknown op
    )
    assert sorted(r["offset"] for r in bad_events(df).collect()) == [1, 2]


def test_merge_adds_new_columns(spark: SparkSession, tmp_path: Path) -> None:
    """Schema evolution comes from the MERGE itself, not from a session config."""
    assert spark.conf.get("spark.databricks.delta.schema.autoMerge.enabled", "false") == "false"
    path = str(tmp_path / "orders")
    merge_changes(
        spark,
        latest_changes(bronze(spark, event("c", 100, 0, order(1, "paid"))), ORDERS),
        path,
        "id",
    )
    wider = latest_changes(bronze(spark, event("u", 200, 1, order(2, "paid"))), ORDERS)
    merge_changes(spark, wider.withColumn("channel", wider["status"]), path, "id")
    df = spark.read.format("delta").load(path)
    assert "channel" in df.columns
    assert df.count() == 2
