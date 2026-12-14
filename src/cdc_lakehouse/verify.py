"""Check silver matches the source: same live keys per table, same order status and amount.

Exits non-zero on any mismatch. Used by `make demo` (and the integration test later).
"""

from __future__ import annotations

import sys

import psycopg

from cdc_lakehouse.config import Settings
from cdc_lakehouse.streaming.silver import TABLES, silver_path
from cdc_lakehouse.streaming.spark import build_spark


def main() -> None:
    s = Settings.from_env()
    spark = build_spark("verify", s)
    spark.sparkContext.setLogLevel("ERROR")
    ok = True
    with psycopg.connect(
        host=s.pg_host, port=s.pg_port, dbname=s.pg_db, user=s.pg_user, password=s.pg_password
    ) as conn:
        for spec in TABLES:
            src = {r[0] for r in conn.execute(f"SELECT {spec.key} FROM {spec.name}").fetchall()}
            live = (
                spark.read.format("delta").load(silver_path(s, spec.name)).where("NOT _is_deleted")
            )
            lake = {r[0] for r in live.select(spec.key).collect()}
            match = src == lake
            ok &= match
            status = "OK" if match else "MISMATCH"
            print(f"{spec.name:<10} source={len(src):>5} silver={len(lake):>5} {status}")
        src_orders = set(conn.execute("SELECT id, status, amount FROM orders").fetchall())
        lake_orders = {
            (r["id"], r["status"], r["amount"])
            for r in spark.read.format("delta")
            .load(silver_path(s, "orders"))
            .where("NOT _is_deleted")
            .collect()
        }
        match = src_orders == lake_orders
        ok &= match
        print(f"orders status+amount identical: {'OK' if match else 'MISMATCH'}")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
