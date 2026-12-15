"""Row-level data-quality rules. A row failing any rule goes to quarantine, not to gold.

Each rule is a Spark SQL predicate that is TRUE for a good row. NULL counts as a failure.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class RowRule:
    name: str
    valid_if: str


ROW_RULES: dict[str, tuple[RowRule, ...]] = {
    "customers": (
        RowRule("email_format", r"email RLIKE '^[^@\\s]+@[^@\\s]+\\.[a-z]{2,}$'"),
        RowRule("country_iso2_upper", "country RLIKE '^[A-Z]{2}$'"),
    ),
    "orders": (
        RowRule("amount_non_negative", "amount >= 0"),
        RowRule(
            "status_known", "status IN ('pending', 'paid', 'shipped', 'delivered', 'cancelled')"
        ),
        RowRule("currency_supported", "currency IN ('EUR', 'GBP', 'USD')"),
        RowRule("customer_valid", "_customer_valid"),
    ),
    "payments": (
        RowRule("amount_positive", "amount > 0"),
        RowRule("method_known", "method IN ('card', 'bank_transfer', 'wallet')"),
        RowRule("order_valid", "_order_valid"),
    ),
}

FK_FLAGS = ("_customer_valid", "_order_valid")


def _exists_flag(df: DataFrame, fk: str, parent: DataFrame, flag: str) -> DataFrame:
    keys = parent.select(F.col("id").alias("_parent_id")).distinct()
    return (
        df.join(keys, df[fk] == keys["_parent_id"], "left")
        .withColumn(flag, F.col("_parent_id").isNotNull())
        .drop("_parent_id")
    )


def split(df: DataFrame, rules: tuple[RowRule, ...]) -> tuple[DataFrame, DataFrame]:
    """-> (valid rows, invalid rows with `_failed_rules` array and `_quarantined_at`)."""
    checks = [F.when(~F.coalesce(F.expr(r.valid_if), F.lit(False)), F.lit(r.name)) for r in rules]
    tagged = df.withColumn("_failed_rules", F.filter(F.array(*checks), lambda x: x.isNotNull()))
    helper_cols = [c for c in FK_FLAGS if c in df.columns]
    valid = tagged.where(F.size("_failed_rules") == 0).drop("_failed_rules", *helper_cols)
    invalid = (
        tagged.where(F.size("_failed_rules") > 0)
        .drop(*helper_cols)
        .withColumn("_quarantined_at", F.current_timestamp())
    )
    return valid, invalid


def split_all(
    tables: dict[str, DataFrame],
) -> tuple[dict[str, DataFrame], dict[str, DataFrame]]:
    """Split parents before children: an order is only valid if its customer passed its rules,
    a payment only if its order did. So all gold marts see the same consistent set of rows."""
    valid: dict[str, DataFrame] = {}
    invalid: dict[str, DataFrame] = {}
    valid["customers"], invalid["customers"] = split(tables["customers"], ROW_RULES["customers"])
    orders = _exists_flag(tables["orders"], "customer_id", valid["customers"], "_customer_valid")
    valid["orders"], invalid["orders"] = split(orders, ROW_RULES["orders"])
    payments = _exists_flag(tables["payments"], "order_id", valid["orders"], "_order_valid")
    valid["payments"], invalid["payments"] = split(payments, ROW_RULES["payments"])
    return valid, invalid
