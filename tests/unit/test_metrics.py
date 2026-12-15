import pytest

from cdc_lakehouse.metrics import (
    delta_versions_behind,
    kafka_lag,
    last_source_offsets,
    parse_kafka_offsets,
)

CHECKPOINT_FILE = """v1
{"batchWatermarkMs":0,"batchTimestampMs":1765800000000,"conf":{}}
{"shop.public.orders":{"0":40},"shop.public.customers":{"0":7}}
"""


def test_reads_source_offsets_from_checkpoint_file() -> None:
    offsets = parse_kafka_offsets(last_source_offsets(CHECKPOINT_FILE))
    assert offsets == {"shop.public.orders": {0: 40}, "shop.public.customers": {0: 7}}


def test_rejects_other_files() -> None:
    with pytest.raises(ValueError):
        last_source_offsets("{}")


def test_kafka_lag_counts_unread_and_unseen_topics() -> None:
    end = {
        "shop.public.orders": {0: 45},
        "shop.public.customers": {0: 7},
        "shop.public.new": {0: 3},
    }
    committed = {"shop.public.orders": {0: 40}, "shop.public.customers": {0: 7}}
    assert kafka_lag(end, committed) == {
        "shop.public.orders": 5,
        "shop.public.customers": 0,
        "shop.public.new": 3,
    }


@pytest.mark.parametrize(
    ("latest", "offset", "behind"),
    [
        (5, '{"reservoirVersion": 6, "index": -1}', 0),  # all of 0..5 done
        (7, '{"reservoirVersion": 6, "index": -1}', 2),  # 6 and 7 waiting
        (6, '{"reservoirVersion": 6, "index": 3}', 1),  # version 6 half read
        (6, '{"reservoirVersion": 6, "index": 9223372036854775707}', 0),  # version 6 done
    ],
)
def test_delta_versions_behind(latest: int, offset: str, behind: int) -> None:
    assert delta_versions_behind(latest, offset) == behind
