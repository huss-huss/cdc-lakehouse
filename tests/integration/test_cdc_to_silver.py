"""End to end on the running stack: a change in Postgres must show up correctly in silver.

Needs `make up` + `make connector` (or a finished `make demo`). Run with `make integration`.
Spark jobs run in the project's Spark image, exactly as in the demo and Airflow.
"""

from __future__ import annotations

import json
import subprocess
import time
import uuid
from collections.abc import Callable, Iterator
from decimal import Decimal
from typing import Any

import psycopg
import pytest

from cdc_lakehouse.config import Settings

pytestmark = pytest.mark.integration


def spark_job(*args: str) -> str:
    run = subprocess.run(
        ["docker", "compose", "run", "--rm", "spark", *args],
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert run.returncode == 0, f"{args} failed:\n{run.stdout[-2000:]}\n{run.stderr[-2000:]}"
    return run.stdout


def silver_orders(ids: list[int]) -> dict[int, dict[str, Any]]:
    out = spark_job(
        "/app/jobs/query.py",
        "--json",
        f"select id, status, amount, _is_deleted from silver_orders where id in "
        f"({','.join(map(str, ids))})",
    )
    rows = [json.loads(ln) for ln in out.splitlines() if ln.startswith("{")]
    return {r["id"]: r for r in rows}


def catch_up_until(
    ids: list[int], done: Callable[[dict[int, dict[str, Any]]], bool], attempts: int = 4
) -> dict[int, dict[str, Any]]:
    """Run the pipeline until silver shows the expected state. Polling (not one fixed sleep)
    covers slow Debezium delivery, and a running `make stream` (then --once only skips)."""
    rows: dict[int, dict[str, Any]] = {}
    for _ in range(attempts):
        time.sleep(3)  # Debezium usually puts a WAL change on Kafka within ~1s
        spark_job("/app/jobs/pipeline.py", "--once")
        rows = silver_orders(ids)
        if done(rows):
            return rows
    pytest.fail(f"silver did not reach the expected state after {attempts} runs: {rows}")


@pytest.fixture(scope="module")
def pg() -> Iterator[psycopg.Connection[Any]]:
    s = Settings.from_env()
    try:
        conn = psycopg.connect(
            host=s.pg_host,
            port=s.pg_port,
            dbname=s.pg_db,
            user=s.pg_user,
            password=s.pg_password,
            autocommit=True,
            connect_timeout=3,
        )
    except psycopg.OperationalError:
        pytest.skip("stack is not running (make up && make connector)")
    with conn:
        yield conn


def test_insert_update_delete_reach_silver(pg: psycopg.Connection[Any]) -> None:
    # Arrange: a fresh customer with two orders, synced to silver.
    email = f"it-{uuid.uuid4().hex[:12]}@example.com"
    cust = pg.execute(
        "INSERT INTO customers (email, full_name, country) VALUES (%s, 'Integration Test', 'DE') "
        "RETURNING id",
        (email,),
    ).fetchone()
    assert cust is not None
    keep, drop = (
        row[0]
        for row in pg.execute(
            "INSERT INTO orders (customer_id, status, amount, currency) "
            "VALUES (%s, 'pending', 10.00, 'EUR'), (%s, 'pending', 20.00, 'EUR') RETURNING id",
            (cust[0], cust[0]),
        ).fetchall()
    )
    before = catch_up_until([keep, drop], lambda r: keep in r and drop in r)
    assert before[keep]["status"] == "pending"
    assert not before[drop]["_is_deleted"]

    # Act: two updates to one row (only the newest may win) and a delete, in one micro-batch.
    pg.execute(
        "UPDATE orders SET status='paid', amount=12.34, updated_at=now() WHERE id=%s", (keep,)
    )
    pg.execute("UPDATE orders SET status='shipped', updated_at=now() WHERE id=%s", (keep,))
    pg.execute("DELETE FROM orders WHERE id=%s", (drop,))
    after = catch_up_until(
        [keep, drop], lambda r: r[keep]["status"] == "shipped" and r[drop]["_is_deleted"]
    )

    # Assert: silver equals the source; the deleted order is kept as a soft delete.
    assert after[keep]["status"] == "shipped"
    assert Decimal(str(after[keep]["amount"])) == Decimal("12.34")
    assert not after[keep]["_is_deleted"]
    assert after[drop]["_is_deleted"]

    # Re-running with no new events changes nothing (idempotent), and the full check passes.
    spark_job("/app/jobs/pipeline.py", "--once")
    assert silver_orders([keep, drop]) == after
    spark_job("/app/jobs/verify.py")
