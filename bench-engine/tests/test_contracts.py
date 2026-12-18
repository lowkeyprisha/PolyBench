"""What the stores send, checked without a server: every SQL statement is recorded through
a stand-in connection, its placeholders are matched against its parameters and it is
parsed by a PostgreSQL / MySQL grammar (pglast / sqlglot, when installed); every MongoDB
document is checked against the live validators of infra/schemas/mongo/schema.js."""

from __future__ import annotations

import contextlib
import dataclasses
import importlib.util
import json
import re
import shutil
import subprocess
from datetime import datetime
from pathlib import Path

import pytest
from benchengine.access import Sampler
from benchengine.client import Client, IdBlock
from benchengine.stores.base import OutOfStock
from benchengine.stores.mongo import MongoStore, history_filter
from benchengine.stores.mysql import MySQLStore
from benchengine.stores.postgres import PostgresStore
from benchengine.telemetry import _MYSQL_QUERY, _PG_QUERY
from benchengine.workloads import OPERATIONS

REPO = Path(__file__).resolve().parents[2]


# ---- SQL ----------------------------------------------------------------------------------------
class Recorder:
    def __init__(self, rowcount: int = 1) -> None:
        self.statements: list[tuple[str, tuple]] = []
        self.rowcount = rowcount

    def run(self, sql: str, params) -> int:
        self.statements.append((sql, tuple(params)))
        return self.rowcount


class FakeCursor:
    def __init__(self, rec: Recorder) -> None:
        self.rec = rec
        self.rowcount = 0

    def execute(self, sql, params=()):
        self.rowcount = self.rec.run(sql, params)
        return self.rowcount

    def fetchone(self):
        return (1, "sku", "name", "cat", "brand", 100, 5, "{}", "d", None, None)

    def fetchall(self):
        return [self.fetchone()]

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeConnection:
    def __init__(self, rec: Recorder) -> None:
        self.rec = rec

    def execute(self, sql, params=()):
        cur = FakeCursor(self.rec)
        cur.execute(sql, params)
        return cur

    def cursor(self):
        return FakeCursor(self.rec)

    @contextlib.contextmanager
    def transaction(self):
        yield

    def begin(self):
        pass

    def commit(self):
        pass

    def rollback(self):
        pass


def _drive_store(store, model) -> None:
    """Every store method, through the same Client code paths the benchmark uses."""
    client = Client(store, Sampler(model, 1, 0), _ALL, order_ids=IdBlock(10**9, 0, 1),
                    ledger_ids=IdBlock(10**10, 0, 1), max_attempts=1, rng_seed=0)
    for op in OPERATIONS:
        for _ in range(3):
            prep = client.prepare(op)
            if prep is not None:
                prep.finish(prep.call())
    for n in range(1, 9):  # every multi-row statement size
        order = client.new_order("pending", "card", n_lines=n)
        store.place_order(order)
        store.checkout(dataclasses.replace(order, order_id=order.order_id + 1, status="paid"),
                       tuple(range(10**11, 10**11 + n)))


class _AllOps:
    name = "ALL"
    mix = tuple((op, 1) for op in OPERATIONS)
    fallbacks: dict = {}
    operations = tuple(OPERATIONS)
    sells_stock = True


_ALL = _AllOps()


def _sql_engines(model):
    for cls in (PostgresStore, MySQLStore):
        rec = Recorder()
        store = cls.__new__(cls)
        store.conn = FakeConnection(rec)
        _drive_store(store, model)
        yield cls.engine, rec.statements


def test_placeholders_match_parameters(model):
    for engine, statements in _sql_engines(model):
        assert len(statements) > 30
        for sql, params in statements:
            assert sql.count("%s") == len(params), (engine, sql)
            for p in params:
                assert isinstance(p, (int, str, datetime, type(None))), (engine, sql, p)
                if isinstance(p, datetime):
                    assert (p.tzinfo is not None) == (engine == "postgres"), (engine, sql)


def _all_sql(model) -> dict[str, set[str]]:
    out: dict[str, set[str]] = {"postgres": {_PG_QUERY}, "mysql": {_MYSQL_QUERY}}
    for engine, statements in _sql_engines(model):
        out[engine] |= {sql for sql, _ in statements}
    return out


def test_postgres_statements_parse(model):
    pglast = pytest.importorskip("pglast")
    for sql in _all_sql(model)["postgres"]:
        n = 0

        def numbered(_):
            nonlocal n
            n += 1
            return f"${n}"

        pglast.parse_sql(re.sub(r"%s", numbered, sql))


def test_mysql_statements_parse(model):
    sqlglot = pytest.importorskip("sqlglot")
    from sqlglot.errors import ErrorLevel

    for sql in _all_sql(model)["mysql"]:
        sqlglot.parse_one(sql.replace("%s", "?"), read="mysql", error_level=ErrorLevel.RAISE)


def test_checkout_locks_products_in_id_order_and_aborts_cleanly(model):
    rec = Recorder()
    store = PostgresStore.__new__(PostgresStore)
    store.conn = FakeConnection(rec)
    client = Client(store, Sampler(model, 1, 0), _ALL, order_ids=IdBlock(10**9, 0, 1),
                    ledger_ids=IdBlock(10**10, 0, 1), max_attempts=1, rng_seed=0)
    order = client.new_order("paid", "card", n_lines=6)
    store.checkout(order, tuple(range(6)))
    decrements = [p[2] for sql, p in rec.statements if "stock = stock -" in sql]
    assert decrements == sorted(decrements) and len(decrements) == 6
    rec.rowcount = 0
    with pytest.raises(OutOfStock):
        store.checkout(order, tuple(range(6)))


# ---- MongoDB documents ---------------------------------------------------------------------------
def _validators():
    node = shutil.which("node")
    if node is None:
        pytest.skip("node is not installed (needed to evaluate schema.js)")
    spec = importlib.util.spec_from_file_location("datagen_contracts", REPO / "data-gen" / "tests" /
                                                  "test_contracts.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    out = subprocess.run([node, "-e", mod._EXTRACT, str(REPO / "infra" / "schemas" / "mongo" / "schema.js")],
                         capture_output=True, text=True, check=True)
    return json.loads(out.stdout), mod.violations


class FakeResult:
    matched_count = 1


class FakeCollection:
    def __init__(self, name: str, docs: list) -> None:
        self.name, self.docs = name, docs
        self.updates: list[tuple[dict, dict]] = []

    def insert_one(self, doc, session=None):
        self.docs.append((self.name, doc))

    def insert_many(self, docs, ordered=True, session=None):
        for d in docs:
            self.docs.append((self.name, d))

    def update_one(self, flt, update, session=None):
        self.updates.append((flt, update))
        return FakeResult()

    def find_one(self, flt):
        return {"_id": flt["_id"], "items": [1]}

    def find(self, flt, projection):
        self.updates.append((flt, projection))
        return self

    def sort(self, *a):
        return self

    def limit(self, n):
        return iter([])


class FakeSession:
    in_transaction = True

    def start_transaction(self):
        pass

    def commit_transaction(self):
        pass

    def abort_transaction(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeClient:
    def start_session(self):
        return FakeSession()


def test_mongo_documents_pass_the_validators(model):
    validators, violations = _validators()
    docs: list = []
    store = MongoStore.__new__(MongoStore)
    store.client = FakeClient()
    store.users, store.products = FakeCollection("users", docs), FakeCollection("products", docs)
    store.orders, store.ledger = FakeCollection("orders", docs), FakeCollection("inventory_ledger", docs)
    _drive_store(store, model)
    kinds = {name for name, _ in docs}
    assert kinds == {"orders", "inventory_ledger"}
    statuses = set()
    for name, doc in docs:
        problems = violations(doc, validators[name])
        assert not problems, (name, doc, problems)
        if name == "orders":
            statuses.add(doc["status"])
            assert doc["item_count"] == len(doc["items"]) and doc["total_cents"] == sum(
                i["quantity"] * i["unit_price_cents"] for i in doc["items"])
    assert {"pending", "paid", "cart"} <= statuses
    reasons = {doc["reason"] for name, doc in docs if name == "inventory_ledger"}
    assert reasons == {"sale", "restock"}


def test_history_filter_is_index_friendly():
    f = history_filter(7, "delivered", 1_700_000_000_000, 1_710_000_000_000)
    assert list(f) == ["user_id", "status", "created_at"]       # equality, equality, range (ESR)
    assert set(f["created_at"]) == {"$gte", "$lt"}
