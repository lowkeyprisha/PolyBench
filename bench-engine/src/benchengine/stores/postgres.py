"""PostgreSQL 16 store (psycopg 3, libpq, binary wheel).

Driver defaults are kept on purpose, as an application would run: autocommit for
single statements, explicit BEGIN/COMMIT for multi-statement operations, and
psycopg's automatic server-side prepare after 5 executions of a statement.
Isolation is the server default, READ COMMITTED (as on MySQL and MongoDB).
"""

from __future__ import annotations

import contextlib

import psycopg
from polybench_common.clients import pg_connect
from polybench_common.settings import PostgresSettings

from ..access import Line
from .base import (
    CONNECTION, CONSTRAINT, DEADLOCK, LOCK_TIMEOUT, OTHER, SERIALIZATION, TIMEOUT,
    NewOrder, OutOfStock, Store, utc_datetime,
)

ORDER_COLUMNS = ("order_id, user_id, status, currency, payment_method, item_count, total_cents, "
                 "ship_city, ship_postal_code, ship_country, created_at, updated_at")

SQL = {
    "product_view": (
        "SELECT product_id, sku, name, category, brand, price_cents, stock, attributes, description, "
        "created_at, updated_at FROM products WHERE product_id = %s"),
    "user_view": (
        "SELECT user_id, email, full_name, country_code, city, tier, created_at FROM users WHERE user_id = %s"),
    "order_view": (
        "SELECT o.order_id, o.user_id, o.status, o.currency, o.payment_method, o.item_count, o.total_cents, "
        "o.ship_city, o.ship_postal_code, o.ship_country, o.created_at, o.updated_at, "
        "i.line_no, i.product_id, i.quantity, i.unit_price_cents "
        "FROM orders o JOIN order_items i ON i.order_id = o.order_id "
        "WHERE o.order_id = %s AND o.created_at = %s ORDER BY i.line_no"),
    "order_history": (
        "SELECT order_id, status, item_count, total_cents, created_at FROM orders "
        "WHERE user_id = %s AND status = %s AND created_at >= %s AND created_at < %s "
        "ORDER BY created_at DESC LIMIT %s"),
    "product_price_update": "UPDATE products SET price_cents = %s, updated_at = %s WHERE product_id = %s",
    "order_status_update": (
        "UPDATE orders SET status = %s, updated_at = %s WHERE order_id = %s AND created_at = %s"),
    "cart_add_order": (
        "UPDATE orders SET item_count = item_count + 1, total_cents = total_cents + %s, updated_at = %s "
        "WHERE order_id = %s AND created_at = %s AND status = 'cart'"),
    "cart_submit": (
        "UPDATE orders SET status = 'pending', payment_method = %s, updated_at = %s "
        "WHERE order_id = %s AND created_at = %s AND status = 'cart'"),
    "stock_increment": "UPDATE products SET stock = stock + %s, updated_at = %s WHERE product_id = %s",
    "stock_decrement": (
        "UPDATE products SET stock = stock - %s, updated_at = %s WHERE product_id = %s AND stock >= %s"),
    "insert_order": f"INSERT INTO orders ({ORDER_COLUMNS}) VALUES ({', '.join(['%s'] * 12)})",
}

# Multi-row VALUES, one statement per row count: one round trip per table.
_ITEMS_SQL = {n: "INSERT INTO order_items (order_id, line_no, product_id, quantity, unit_price_cents) VALUES "
                 + ", ".join(["(%s, %s, %s, %s, %s)"] * n) for n in range(1, 9)}
_LEDGER_SQL = {n: "INSERT INTO inventory_ledger (ledger_id, product_id, order_id, delta, reason, created_at) VALUES "
                  + ", ".join(["(%s, %s, %s, %s, %s, %s)"] * n) for n in range(1, 9)}


def order_params(order: NewOrder) -> tuple:
    ts = utc_datetime(order.created_ms)
    a = order.address
    return (order.order_id, order.user_id, order.status, a.currency, order.payment_method, order.item_count,
            order.total_cents, a.city, a.postal_code, a.country, ts, ts)


def item_params(order_id: int, lines: tuple[Line, ...] | list[Line]) -> list:
    out: list = []
    for line in lines:
        out += (order_id, line.line_no, line.product_id, line.quantity, line.unit_price_cents)
    return out


class PostgresStore(Store):
    engine = "postgres"

    def __init__(self, settings: PostgresSettings, *, op_timeout_s: float, application_name: str) -> None:
        self.settings = settings
        self.op_timeout_ms = int(op_timeout_s * 1000)
        self.application_name = application_name
        self.conn = self._connect()

    def _connect(self) -> psycopg.Connection:
        conn = pg_connect(self.settings, autocommit=True, application_name=self.application_name)
        conn.execute(f"SET statement_timeout = {self.op_timeout_ms}")
        return conn

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self.conn.close()

    def reconnect(self) -> None:
        self.close()
        self.conn = self._connect()

    def classify(self, exc: BaseException) -> str:
        if isinstance(exc, psycopg.Error):
            state = exc.sqlstate or ""
            if state == "40P01":
                return DEADLOCK
            if state == "40001":
                return SERIALIZATION
            if state == "55P03":
                return LOCK_TIMEOUT
            if state == "57014":
                return TIMEOUT
            if state.startswith("23"):
                return CONSTRAINT
            if state.startswith("08") or state in ("57P01", "57P02", "57P03") or self.conn.broken or self.conn.closed:
                return CONNECTION
        elif isinstance(exc, OSError):
            return CONNECTION
        return OTHER

    # ---- reads ------------------------------------------------------------------------------
    def product_view(self, product_id: int) -> int:
        return 1 if self.conn.execute(SQL["product_view"], (product_id,)).fetchone() else 0

    def user_view(self, user_id: int) -> int:
        return 1 if self.conn.execute(SQL["user_view"], (user_id,)).fetchone() else 0

    def order_view(self, order_id: int, created_ms: int) -> int:
        return len(self.conn.execute(SQL["order_view"], (order_id, utc_datetime(created_ms))).fetchall())

    def order_history(self, user_id: int, status: str, from_ms: int, to_ms: int, limit: int) -> int:
        rows = self.conn.execute(SQL["order_history"],
                                 (user_id, status, utc_datetime(from_ms), utc_datetime(to_ms), limit)).fetchall()
        return len(rows)

    # ---- writes -----------------------------------------------------------------------------
    def product_price_update(self, product_id: int, price_cents: int, now_ms: int) -> int:
        return self.conn.execute(SQL["product_price_update"],
                                 (price_cents, utc_datetime(now_ms), product_id)).rowcount

    def place_order(self, order: NewOrder) -> None:
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.execute(SQL["insert_order"], order_params(order))
            cur.execute(_ITEMS_SQL[order.item_count], item_params(order.order_id, order.lines))

    def order_status_update(self, order_id: int, created_ms: int, status: str, now_ms: int) -> int:
        return self.conn.execute(SQL["order_status_update"],
                                 (status, utc_datetime(now_ms), order_id, utc_datetime(created_ms))).rowcount

    def cart_open(self, order: NewOrder) -> None:
        self.place_order(order)

    def cart_add(self, order_id: int, created_ms: int, line: Line, now_ms: int) -> int:
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.execute(SQL["cart_add_order"],
                        (line.amount, utc_datetime(now_ms), order_id, utc_datetime(created_ms)))
            if cur.rowcount != 1:
                return 0  # no open cart: leaving the block commits an empty transaction
            cur.execute(_ITEMS_SQL[1], item_params(order_id, [line]))
            return 1

    def cart_submit(self, order_id: int, created_ms: int, payment_method: str, now_ms: int) -> int:
        return self.conn.execute(SQL["cart_submit"], (payment_method, utc_datetime(now_ms), order_id,
                                                      utc_datetime(created_ms))).rowcount

    def stock_receipt(self, ledger_id: int, product_id: int, quantity: int, now_ms: int) -> None:
        ts = utc_datetime(now_ms)
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.execute(SQL["stock_increment"], (quantity, ts, product_id))
            if cur.rowcount != 1:
                raise LookupError(f"product {product_id} does not exist")
            cur.execute(_LEDGER_SQL[1], (ledger_id, product_id, None, quantity, "restock", ts))

    def checkout(self, order: NewOrder, ledger_ids: tuple[int, ...]) -> None:
        ts = utc_datetime(order.created_ms)
        with self.conn.transaction(), self.conn.cursor() as cur:
            # Lock rows in product-id order: concurrent checkouts cannot deadlock on products.
            for line in sorted(order.lines, key=lambda x: x.product_id):
                cur.execute(SQL["stock_decrement"], (line.quantity, ts, line.product_id, line.quantity))
                if cur.rowcount != 1:
                    raise OutOfStock(line.product_id)  # leaving the block rolls back
            cur.execute(SQL["insert_order"], order_params(order))
            cur.execute(_ITEMS_SQL[order.item_count], item_params(order.order_id, order.lines))
            ledger: list = []
            for lid, line in zip(ledger_ids, order.lines, strict=True):
                ledger += (lid, line.product_id, order.order_id, -line.quantity, "sale", ts)
            cur.execute(_LEDGER_SQL[order.item_count], ledger)
