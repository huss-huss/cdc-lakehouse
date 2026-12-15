"""Synthetic shop traffic: inserts, updates and deletes against the source Postgres.

Run: python -m cdc_lakehouse.generator --events 300 [--seed 42] [--sleep 0.05]
"""

from __future__ import annotations

import argparse
import random
import time
import uuid
from decimal import Decimal
from enum import StrEnum

import psycopg

from cdc_lakehouse.config import Settings


class Action(StrEnum):
    NEW_CUSTOMER = "new_customer"
    UPDATE_CUSTOMER = "update_customer"
    NEW_ORDER = "new_order"
    ADVANCE_ORDER = "advance_order"
    CANCEL_ORDER = "cancel_order"
    DELETE_ORDER = "delete_order"
    BAD_DATA = "bad_data"


# Relative frequency of each action. Mostly new orders and status changes, a few deletes.
WEIGHTS: dict[Action, int] = {
    Action.NEW_CUSTOMER: 10,
    Action.UPDATE_CUSTOMER: 5,
    Action.NEW_ORDER: 35,
    Action.ADVANCE_ORDER: 35,
    Action.CANCEL_ORDER: 8,
    Action.DELETE_ORDER: 7,
    # Rows a buggy upstream app could write (the DB has no CHECK for them): feeds quarantine.
    Action.BAD_DATA: 2,
}

# Happy-path order lifecycle. A payment row is written on pending -> paid.
NEXT_STATUS: dict[str, str] = {"pending": "paid", "paid": "shipped", "shipped": "delivered"}

COUNTRIES = ("DE", "FR", "NL", "ES", "IT", "GB", "US")
CURRENCIES = ("EUR", "EUR", "EUR", "GBP", "USD")
METHODS = ("card", "bank_transfer", "wallet")
FIRST = ("Ana", "Ben", "Chen", "Dina", "Emil", "Fatima", "Goran", "Hana", "Ivo", "Jade")
LAST = ("Meyer", "Rossi", "Novak", "Silva", "Khan", "Dubois", "Berg", "Ito")


def next_status(current: str) -> str | None:
    """Next status in the order lifecycle, or None if the order is finished."""
    return NEXT_STATUS.get(current)


def choose_action(rng: random.Random, has_customers: bool) -> Action:
    """Pick a weighted action; with no customers yet, the only valid action is creating one."""
    if not has_customers:
        return Action.NEW_CUSTOMER
    actions = list(WEIGHTS)
    return rng.choices(actions, weights=[WEIGHTS[a] for a in actions])[0]


def random_amount(rng: random.Random) -> Decimal:
    return Decimal(rng.randint(500, 50_000)).scaleb(-2)


class Generator:
    def __init__(self, conn: psycopg.Connection[tuple[object, ...]], rng: random.Random) -> None:
        self.conn = conn
        self.rng = rng

    def _one(self, sql: str, params: tuple[object, ...] = ()) -> tuple[object, ...] | None:
        return self.conn.execute(sql, params).fetchone()

    def _random_id(self, sql: str) -> int | None:
        row = self._one(sql + " ORDER BY random() LIMIT 1")
        return int(str(row[0])) if row else None

    def run_one(self) -> Action:
        has_customers = self._one("SELECT 1 FROM customers LIMIT 1") is not None
        action = choose_action(self.rng, has_customers)
        handler = {
            Action.NEW_CUSTOMER: self.new_customer,
            Action.UPDATE_CUSTOMER: self.update_customer,
            Action.NEW_ORDER: self.new_order,
            Action.ADVANCE_ORDER: self.advance_order,
            Action.CANCEL_ORDER: self.cancel_order,
            Action.DELETE_ORDER: self.delete_order,
            Action.BAD_DATA: self.bad_data,
        }[action]
        with self.conn.transaction():
            handler()
        return action

    def new_customer(self) -> None:
        first, last = self.rng.choice(FIRST), self.rng.choice(LAST)
        tag = uuid.uuid4().hex[:8]  # not from the seeded RNG, so re-runs never collide
        self.conn.execute(
            "INSERT INTO customers (email, full_name, country) VALUES (%s, %s, %s)",
            (
                f"{first}.{last}.{tag}@example.com".lower(),
                f"{first} {last}",
                self.rng.choice(COUNTRIES),
            ),
        )

    def update_customer(self) -> None:
        cid = self._random_id("SELECT id FROM customers")
        self.conn.execute(
            "UPDATE customers SET country = %s, updated_at = now() WHERE id = %s",
            (self.rng.choice(COUNTRIES), cid),
        )

    def new_order(self) -> None:
        cid = self._random_id("SELECT id FROM customers")
        self.conn.execute(
            "INSERT INTO orders (customer_id, status, amount, currency) "
            "VALUES (%s, 'pending', %s, %s)",
            (cid, random_amount(self.rng), self.rng.choice(CURRENCIES)),
        )

    def advance_order(self) -> None:
        row = self._one(
            "SELECT id, status, amount FROM orders "
            "WHERE status IN ('pending', 'paid', 'shipped') ORDER BY random() LIMIT 1"
        )
        if row is None:
            return self.new_order()
        oid, status, amount = row
        new = next_status(str(status))
        self.conn.execute(
            "UPDATE orders SET status = %s, updated_at = now() WHERE id = %s", (new, oid)
        )
        if new == "paid":
            self.conn.execute(
                "INSERT INTO payments (order_id, amount, method) VALUES (%s, %s, %s)",
                (oid, amount, self.rng.choice(METHODS)),
            )
        return None

    def cancel_order(self) -> None:
        oid = self._random_id("SELECT id FROM orders WHERE status = 'pending'")
        if oid is not None:
            self.conn.execute(
                "UPDATE orders SET status = 'cancelled', updated_at = now() WHERE id = %s", (oid,)
            )

    def bad_data(self) -> None:
        if self.rng.random() < 0.5:
            self.conn.execute(
                "INSERT INTO customers (email, full_name, country) VALUES (%s, 'Bad Row', 'de')",
                (f"not-an-email-{uuid.uuid4().hex[:8]}",),
            )
        else:
            cid = self._random_id("SELECT id FROM customers")
            self.conn.execute(
                "INSERT INTO orders (customer_id, status, amount, currency) "
                "VALUES (%s, 'pending', %s, 'XXX')",
                (cid, random_amount(self.rng)),
            )

    def delete_order(self) -> None:
        # Hard delete (e.g. GDPR / test-order cleanup); payments go with it via ON DELETE CASCADE.
        oid = self._random_id("SELECT id FROM orders WHERE status IN ('cancelled', 'delivered')")
        if oid is not None:
            self.conn.execute("DELETE FROM orders WHERE id = %s", (oid,))


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--events", type=int, default=300)
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--sleep", type=float, default=0.0, help="seconds between events")
    args = p.parse_args(argv)

    s = Settings.from_env()
    rng = random.Random(args.seed)
    counts: dict[Action, int] = dict.fromkeys(Action, 0)
    with psycopg.connect(
        host=s.pg_host,
        port=s.pg_port,
        dbname=s.pg_db,
        user=s.pg_user,
        password=s.pg_password,
        autocommit=True,
    ) as conn:
        gen = Generator(conn, rng)
        for _ in range(args.events):
            counts[gen.run_one()] += 1
            if args.sleep:
                time.sleep(args.sleep)
    print(" ".join(f"{a.value}={n}" for a, n in counts.items()))


if __name__ == "__main__":
    main()
