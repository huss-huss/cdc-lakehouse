"""Great Expectations (GX Core 1.x) suites: dataset-level gates on silver and gold.

Row rules (rules.py) remove bad rows; these suites check what rows alone can't show
(uniqueness, volumes, allowed sets on the whole table). A failed suite stops the gold refresh.
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import cache
from typing import Any

import great_expectations as gx
import great_expectations.expectations as gxe
from pyspark.sql import DataFrame

STATUSES = ["pending", "paid", "shipped", "delivered", "cancelled"]
CURRENCIES = ["EUR", "GBP", "USD"]
METHODS = ["card", "bank_transfer", "wallet"]


def _suite_expectations() -> dict[str, list[Any]]:
    return {
        "silver_customers": [
            gxe.ExpectTableRowCountToBeBetween(min_value=1),
            gxe.ExpectColumnValuesToNotBeNull(column="id"),
            gxe.ExpectColumnValuesToBeUnique(column="id"),
            gxe.ExpectColumnValuesToBeUnique(column="email"),
        ],
        "silver_orders": [
            gxe.ExpectTableRowCountToBeBetween(min_value=1),
            gxe.ExpectColumnValuesToBeUnique(column="id"),
            gxe.ExpectColumnValuesToNotBeNull(column="customer_id"),
            gxe.ExpectColumnValuesToBeInSet(column="status", value_set=STATUSES),
            gxe.ExpectColumnValuesToBeInSet(column="currency", value_set=CURRENCIES),
            gxe.ExpectColumnValuesToBeBetween(column="amount", min_value=0, max_value=100_000),
        ],
        "silver_payments": [
            gxe.ExpectColumnValuesToBeUnique(column="id"),
            gxe.ExpectColumnValuesToBeInSet(column="method", value_set=METHODS),
            gxe.ExpectColumnValuesToBeBetween(column="amount", min_value=0.01),
        ],
        "gold_daily_revenue": [
            gxe.ExpectCompoundColumnsToBeUnique(column_list=["order_date", "currency"]),
            gxe.ExpectColumnValuesToNotBeNull(column="order_date"),
            gxe.ExpectColumnValuesToBeBetween(column="revenue", min_value=0),
            gxe.ExpectColumnValuesToBeInSet(column="currency", value_set=CURRENCIES),
        ],
        "gold_customer_ltv": [
            gxe.ExpectCompoundColumnsToBeUnique(column_list=["customer_id", "currency"]),
            gxe.ExpectColumnValuesToBeBetween(column="lifetime_value", min_value=0),
            gxe.ExpectColumnValuesToBeBetween(column="orders", min_value=1),
        ],
    }


@dataclass(frozen=True)
class CheckResult:
    suite: str
    success: bool
    evaluated: int
    failed: tuple[str, ...]


@cache
def _context() -> Any:
    ctx = gx.get_context(mode="ephemeral")
    # persist=False: GX would cache each DataFrame, which Databricks serverless rejects.
    source = ctx.data_sources.add_spark(name="lake", persist=False)
    for name, expectations in _suite_expectations().items():
        suite = ctx.suites.add(gx.ExpectationSuite(name=name))
        for e in expectations:
            suite.add_expectation(e)
        batch = source.add_dataframe_asset(name=name).add_batch_definition_whole_dataframe(name)
        ctx.validation_definitions.add(gx.ValidationDefinition(name=name, data=batch, suite=suite))
    return ctx


def suite_names() -> list[str]:
    return list(_suite_expectations())


def validate(suite: str, df: DataFrame) -> CheckResult:
    result = _context().validation_definitions.get(suite).run(batch_parameters={"dataframe": df})
    failed = tuple(
        f"{r.expectation_config.type}({r.expectation_config.kwargs.get('column') or ''})"
        for r in result.results
        if not r.success
    )
    return CheckResult(suite, bool(result.success), len(result.results), failed)
