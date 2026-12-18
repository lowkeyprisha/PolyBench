"""MySQL 8.4 store (PyMySQL).

PyMySQL is the driver the loader already uses. It keeps all three engines on
unencrypted connections: MySQL 8.4 authenticates with caching_sha2_password, whose
full handshake over a plain connection needs the server's RSA key, which PyMySQL
fetches (with `cryptography`) while the C-based mysql-connector cannot without TLS.
Its protocol parsing runs in Python, so worker processes report their CPU use and
a client-bound run is flagged (see runner.py).

Sessions: autocommit for single statements, START TRANSACTION/COMMIT for
multi-statement operations, READ COMMITTED (server default in my.cnf), and the
FOUND_ROWS client flag so UPDATE reports matched rows, as PostgreSQL and MongoDB do.
max_execution_time bounds SELECTs; innodb_lock_wait_timeout (10 s) bounds waits.
"""

from __future__ import annotations

import contextlib
import json

import pymysql
from pymysql.constants import CLIENT
from polybench_common.clients import mysql_connect
from polybench_common.settings import MySQLSettings

from ..access import Line
from .base import (
    CONNECTION, CONSTRAINT, DEADLOCK, LOCK_TIMEOUT, OTHER, TIMEOUT,
    NewOrder, OutOfStock, Store, naive_utc_datetime,
)
from .postgres import SQL as PG_SQL, item_params

# The statements are textually identical to PostgreSQL's (both drivers use %s).
SQL = dict(PG_SQL)

_ITEMS_SQL = {n: "INSERT INTO order_items (order_id, line_no, product_id, quantity, unit_price_cents) VALUES "
                 + ", ".join(["(%s, %s, %s, %s, %s)"] * n) for n in range(1, 9)}
_LEDGER_SQL = {n: "INSERT INTO inventory_ledger (ledger_id, product_id, order_id, delta, reason, created_at) VALUES "
                  + ", ".join(["(%s, %s, %s, %s, %s, %s)"] * n) for n in range(1, 9)}

_DEADLOCK = 1213
_LOCK_WAIT_TIMEOUT = 1205
_QUERY_TIMEOUT = 3024            # ER_QUERY_TIMEOUT (max_execution_time)
_CONSTRAINT = {1062, 1452, 3819, 4025}
_CONNECTION = {2003, 2006, 2013, 2014, 2055, 1053, 1927, 4031}


def order_params(order: NewOrder) -> tuple:
    ts = naive_utc_datetime(order.created_ms)
    a = order.address
    return (order.order_id, order.user_id, order.status, a.currency, order.payment_method, order.item_count,
            order.total_cents, a.city, a.postal_code, a.country, ts, ts)


class MySQLStore(Store):
    engine = "mysql"

    def __init__(self, settings: MySQLSettings, *, op_timeout_s: float, application_name: str) -> None:
        self.settings = settings
        self.op_timeout_ms = int(op_timeout_s * 1000)
        self.application_name = application_name
        self.conn = self._connect()

    def _connect(self) -> pymysql.Connection:
        conn = mysql_connect(self.settings, autocommit=True, client_flag=CLIENT.FOUND_ROWS,
                             program_name=self.application_name)
        with conn.cursor() as cur:
            cur.execute(f"SET SESSION max_execution_time = {self.op_timeout_ms}")
        return conn

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self.conn.close()

    def reconnect(self) -> None:
        self.close()
        self.conn = self._connect()

    def classify(self, exc: BaseException) -> str:
        if isinstance(exc, pymysql.err.InterfaceError):
            return CONNECTION
        if isinstance(exc, pymysql.err.MySQLError):
            code = exc.args[0] if exc.args and isinstance(exc.args[0], int) else 0
            if code == _DEADLOCK:
                return DEADLOCK
            if code == _LOCK_WAIT_TIMEOUT:
                return LOCK_TIMEOUT
            if code == _QUERY_TIMEOUT:
                return TIMEOUT
            if code in _CONSTRAINT or isinstance(exc, pymysql.err.IntegrityError):
                return CONSTRAINT
            if code in _CONNECTION:
                return CONNECTION
        elif isinstance(exc, OSError):
            return CONNECTION
        return OTHER

    # ---- helpers ----------------------------------------------------------------------------
    def _one(self, sql: str, params: tuple) -> int:
        with self.conn.cursor() as cur:
            return cur.execute(sql, params)

    @contextlib.contextmanager
    def _transaction(self):
        self.conn.begin()
        try:
            with self.conn.cursor() as cur:
                yield cur
        except BaseException:
            with contextlib.suppress(Exception):
                self.conn.rollback()
            raise
        else:
            self.conn.commit()

    # ---- reads ------------------------------------------------------------------------------
    def product_view(self, product_id: int) -> int:
        with self.conn.cursor() as cur:
            cur.execute(SQL["product_view"], (product_id,))
            row = cur.fetchone()
        if row is None:
            return 0
        json.loads(row[7])  # decode the JSON document, as psycopg and pymongo do implicitly
        return 1

    def user_view(self, user_id: int) -> int:
        with self.conn.cursor() as cur:
            cur.execute(SQL["user_view"], (user_id,))
            return 1 if cur.fetchone() else 0

    def order_view(self, order_id: int, created_ms: int) -> int:
        with self.conn.cursor() as cur:
            cur.execute(SQL["order_view"], (order_id, naive_utc_datetime(created_ms)))
            return len(cur.fetchall())

    def order_history(self, user_id: int, status: str, from_ms: int, to_ms: int, limit: int) -> int:
        with self.conn.cursor() as cur:
            cur.execute(SQL["order_history"], (user_id, status, naive_utc_datetime(from_ms),
                                               naive_utc_datetime(to_ms), limit))
            return len(cur.fetchall())

    # ---- writes -----------------------------------------------------------------------------
    def product_price_update(self, product_id: int, price_cents: int, now_ms: int) -> int:
        return self._one(SQL["product_price_update"], (price_cents, naive_utc_datetime(now_ms), product_id))

    def place_order(self, order: NewOrder) -> None:
        with self._transaction() as cur:
            cur.execute(SQL["insert_order"], order_params(order))
            cur.execute(_ITEMS_SQL[order.item_count], item_params(order.order_id, order.lines))

    def order_status_update(self, order_id: int, created_ms: int, status: str, now_ms: int) -> int:
        return self._one(SQL["order_status_update"], (status, naive_utc_datetime(now_ms), order_id,
                                                      naive_utc_datetime(created_ms)))

    def cart_open(self, order: NewOrder) -> None:
        self.place_order(order)

    def cart_add(self, order_id: int, created_ms: int, line: Line, now_ms: int) -> int:
        with self._transaction() as cur:
            if cur.execute(SQL["cart_add_order"], (line.amount, naive_utc_datetime(now_ms), order_id,
                                                   naive_utc_datetime(created_ms))) != 1:
                return 0
            cur.execute(_ITEMS_SQL[1], item_params(order_id, [line]))
            return 1

    def cart_submit(self, order_id: int, created_ms: int, payment_method: str, now_ms: int) -> int:
        return self._one(SQL["cart_submit"], (payment_method, naive_utc_datetime(now_ms), order_id,
                                              naive_utc_datetime(created_ms)))

    def stock_receipt(self, ledger_id: int, product_id: int, quantity: int, now_ms: int) -> None:
        ts = naive_utc_datetime(now_ms)
        with self._transaction() as cur:
            if cur.execute(SQL["stock_increment"], (quantity, ts, product_id)) != 1:
                raise LookupError(f"product {product_id} does not exist")
            cur.execute(_LEDGER_SQL[1], (ledger_id, product_id, None, quantity, "restock", ts))

    def checkout(self, order: NewOrder, ledger_ids: tuple[int, ...]) -> None:
        ts = naive_utc_datetime(order.created_ms)
        with self._transaction() as cur:
            for line in sorted(order.lines, key=lambda x: x.product_id):
                if cur.execute(SQL["stock_decrement"], (line.quantity, ts, line.product_id, line.quantity)) != 1:
                    raise OutOfStock(line.product_id)
            cur.execute(SQL["insert_order"], order_params(order))
            cur.execute(_ITEMS_SQL[order.item_count], item_params(order.order_id, order.lines))
            ledger: list = []
            for lid, line in zip(ledger_ids, order.lines, strict=True):
                ledger += (lid, line.product_id, order.order_id, -line.quantity, "sale", ts)
            cur.execute(_LEDGER_SQL[order.item_count], ledger)
