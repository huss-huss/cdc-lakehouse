from datetime import datetime
from decimal import Decimal

from pyspark.sql import DataFrame, SparkSession

from cdc_lakehouse.batch import customer_ltv, daily_revenue
from cdc_lakehouse.quality import gx_checks
from cdc_lakehouse.quality.rules import split_all

T1 = datetime(2026, 12, 1, 9)
T2 = datetime(2026, 12, 2, 9)

CUSTOMERS = (
    "id long, email string, full_name string, country string, "
    "created_at timestamp, updated_at timestamp"
)
ORDERS = (
    "id long, customer_id long, status string, amount decimal(10,2), currency string, "
    "created_at timestamp, updated_at timestamp"
)
PAYMENTS = "id long, order_id long, amount decimal(10,2), method string, created_at timestamp"


def tables(spark: SparkSession) -> dict[str, DataFrame]:
    d = Decimal
    return {
        "customers": spark.createDataFrame(
            [
                (1, "ana@example.com", "Ana", "DE", T1, T1),
                (2, "not-an-email", "Bad", "de", T1, T1),  # 2 failures
            ],
            CUSTOMERS,
        ),
        "orders": spark.createDataFrame(
            [
                (10, 1, "paid", d("100.00"), "EUR", T1, T1),
                (11, 1, "cancelled", d("50.00"), "EUR", T1, T1),
                (12, 1, "delivered", d("20.00"), "EUR", T2, T2),
                (13, 1, "pending", d("5.00"), "XXX", T2, T2),  # bad currency
                (14, 99, "paid", d("7.00"), "EUR", T2, T2),  # orphan: no customer 99
                (15, 2, "paid", d("9.00"), "EUR", T2, T2),  # customer 2 is quarantined
            ],
            ORDERS,
        ),
        "payments": spark.createDataFrame(
            [
                (100, 10, d("100.00"), "card", T1),
                (101, 77, d("1.00"), "card", T1),  # orphan
                (102, 13, d("5.00"), "card", T1),  # its order is quarantined
            ],
            PAYMENTS,
        ),
    }


def test_quarantine_split_tags_failed_rules(spark: SparkSession) -> None:
    valid, invalid = split_all(tables(spark))
    bad = {r["id"]: sorted(r["_failed_rules"]) for r in invalid["customers"].collect()}
    assert bad == {2: ["country_iso2_upper", "email_format"]}
    bad_orders = {r["id"]: list(r["_failed_rules"]) for r in invalid["orders"].collect()}
    assert bad_orders == {
        13: ["currency_supported"],
        14: ["customer_valid"],
        15: ["customer_valid"],
    }
    assert sorted(r["id"] for r in invalid["payments"].collect()) == [101, 102]
    assert sorted(r["id"] for r in valid["orders"].collect()) == [10, 11, 12]
    assert "_customer_valid" not in valid["orders"].columns
    assert "_failed_rules" not in valid["orders"].columns


def test_daily_revenue_counts_only_paid_statuses(spark: SparkSession) -> None:
    valid, _ = split_all(tables(spark))
    rows = {r["order_date"].day: r for r in daily_revenue(valid["orders"]).collect()}
    assert (
        rows[1]["orders"] == 2 and rows[1]["paid_orders"] == 1 and rows[1]["cancelled_orders"] == 1
    )
    assert rows[1]["revenue"] == Decimal("100.00")
    assert rows[2]["revenue"] == Decimal("20.00")


def test_customer_ltv(spark: SparkSession) -> None:
    valid, _ = split_all(tables(spark))
    (row,) = customer_ltv(valid["customers"], valid["orders"]).collect()
    assert (row["customer_id"], row["orders"], row["lifetime_value"]) == (1, 3, Decimal("120.00"))
    assert row["country"] == "DE"


def test_gx_gates_pass_on_valid_and_fail_on_bad(spark: SparkSession) -> None:
    valid, _ = split_all(tables(spark))
    assert gx_checks.validate("silver_orders", valid["orders"]).success
    assert gx_checks.validate("gold_daily_revenue", daily_revenue(valid["orders"])).success

    raw_orders = tables(spark)["orders"]  # still has currency XXX
    r = gx_checks.validate("silver_orders", raw_orders)
    assert not r.success
    assert any("in_set" in f and "currency" in f for f in r.failed)
