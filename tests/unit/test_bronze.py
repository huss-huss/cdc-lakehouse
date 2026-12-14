import json
from datetime import datetime

from pyspark.sql import SparkSession

from cdc_lakehouse.streaming.bronze import parse_envelope


def test_parse_envelope_extracts_fields(spark: SparkSession) -> None:
    value = json.dumps(
        {"op": "u", "ts_ms": 1800, "source": {"lsn": 4242, "ts_ms": 1700}, "after": {"id": 1}}
    )
    kafka = spark.createDataFrame(
        [(b'{"id":1}', value.encode(), "shop.public.orders", 0, 7, datetime(2026, 1, 1))],
        "key binary, value binary, topic string, partition int, offset long, timestamp timestamp",
    )
    row = parse_envelope(kafka).collect()[0]
    assert row["table"] == "orders"
    assert (row["op"], row["lsn"], row["source_ts_ms"], row["offset"]) == ("u", 4242, 1700, 7)
    assert row["debezium_ts_ms"] == 1800
    assert row["key"] == '{"id":1}'
    assert json.loads(row["value"])["after"] == {"id": 1}
