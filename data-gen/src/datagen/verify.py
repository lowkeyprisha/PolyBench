"""Prove that every engine holds exactly the generated dataset.

Aggregate check (fast, one scan per table): row counts, id sums, amount sums,
status/tier/reason counts and timestamp bounds per table, queried from the database
and compared with the plan manifest. A single missing, duplicated, truncated or
shifted value changes at least one aggregate.

Deep check (optional, joins inside the database):
  * stock      products.stock equals the sum of the product's inventory_ledger deltas
  * orders     every order has item_count lines whose quantity * unit_price sums to
               total_cents (MongoDB: the embedded items array)
These are the invariants the W5 checkout transaction must preserve, so the same
checks validate an engine's ACID behaviour after a benchmark run.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime, timedelta
from typing import Any

from polybench_common.clients import mongo_client, mysql_connect, pg_connect
from polybench_common.domain import LEDGER_REASONS, ORDER_STATUSES, TIERS
from polybench_common.settings import Settings

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MS = timedelta(milliseconds=1)


def _count_if(column: str, value: str) -> str:
    return f"SUM(CASE WHEN {column} = '{value}' THEN 1 ELSE 0 END)"


# (table, [(manifest key, SQL expression)]), portable between PostgreSQL and MySQL.
SQL_AGGREGATES: dict[str, list[tuple[str, str]]] = {
    "users": [
        ("rows", "COUNT(*)"), ("sum_id", "COALESCE(SUM(user_id), 0)"),
        ("min_created_ms", "MIN(created_at)"), ("max_created_ms", "MAX(created_at)"),
        *[(f"tier_{t}", _count_if("tier", t)) for t in TIERS],
    ],
    "products": [
        ("rows", "COUNT(*)"), ("sum_id", "COALESCE(SUM(product_id), 0)"),
        ("sum_price_cents", "COALESCE(SUM(price_cents), 0)"), ("sum_stock", "COALESCE(SUM(stock), 0)"),
        ("min_created_ms", "MIN(created_at)"), ("max_created_ms", "MAX(created_at)"),
        ("max_updated_ms", "MAX(updated_at)"),
    ],
    "orders": [
        ("rows", "COUNT(*)"), ("sum_id", "COALESCE(SUM(order_id), 0)"),
        ("sum_user_id", "COALESCE(SUM(user_id), 0)"), ("sum_total_cents", "COALESCE(SUM(total_cents), 0)"),
        ("sum_item_count", "COALESCE(SUM(item_count), 0)"),
        ("min_created_ms", "MIN(created_at)"), ("max_created_ms", "MAX(created_at)"),
        ("max_updated_ms", "MAX(updated_at)"),
        *[(f"status_{s}", _count_if("status", s)) for s in ORDER_STATUSES],
    ],
    "order_items": [
        ("rows", "COUNT(*)"), ("sum_quantity", "COALESCE(SUM(quantity), 0)"),
        ("sum_amount_cents", "COALESCE(SUM(quantity * unit_price_cents), 0)"),
        ("sum_product_id", "COALESCE(SUM(product_id), 0)"),
    ],
    "inventory_ledger": [
        ("rows", "COUNT(*)"), ("sum_id", "COALESCE(SUM(ledger_id), 0)"),
        ("sum_delta", "COALESCE(SUM(delta), 0)"),
        ("null_order_id", "SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END)"),
        *[(f"reason_{r}", _count_if("reason", r)) for r in LEDGER_REASONS],
        ("min_created_ms", "MIN(created_at)"), ("max_created_ms", "MAX(created_at)"),
    ],
}

SQL_DEEP = {
    "stock_mismatches": (
        "SELECT COUNT(*) FROM products p LEFT JOIN ("
        "SELECT product_id, SUM(delta) AS s FROM inventory_ledger GROUP BY product_id"
        ") l ON l.product_id = p.product_id WHERE p.stock <> COALESCE(l.s, 0)"),
    "order_mismatches": (
        "SELECT COUNT(*) FROM orders o LEFT JOIN ("
        "SELECT order_id, COUNT(*) AS n, SUM(quantity * unit_price_cents) AS s FROM order_items GROUP BY order_id"
        ") i ON i.order_id = o.order_id "
        "WHERE i.order_id IS NULL OR o.item_count <> i.n OR o.total_cents <> i.s"),
}


def _to_int(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        ts = value if value.tzinfo else value.replace(tzinfo=UTC)  # MySQL DATETIME is UTC by convention
        return (ts - _EPOCH) // _MS
    return int(value)


def _sql_runner(engine: str, settings: Settings):
    if engine == "postgres":
        conn = pg_connect(settings.postgres, autocommit=True)
        return conn, lambda sql: conn.execute(sql).fetchone()
    if engine == "mysql":
        conn = mysql_connect(settings.mysql, autocommit=True)

        def run(sql: str):
            with conn.cursor() as cur:
                cur.execute(sql)
                return cur.fetchone()
        return conn, run
    raise ValueError(engine)


def sql_aggregates(engine: str, settings: Settings, deep: bool) -> dict[str, Any]:
    conn, run = _sql_runner(engine, settings)
    try:
        tables = {}
        for table, exprs in SQL_AGGREGATES.items():
            row = run(f"SELECT {', '.join(e for _, e in exprs)} FROM {table}")
            tables[table] = {key: _to_int(v) for (key, _), v in zip(exprs, row, strict=True)}
        checks = {name: int(run(sql)[0]) for name, sql in SQL_DEEP.items()} if deep else {}
        return {"tables": tables, "deep": checks}
    finally:
        conn.close()


def _cond_count(field: str, value: Any) -> dict:
    return {"$sum": {"$cond": [{"$eq": [field, value]}, 1, 0]}}


_LINE_AMOUNTS = {"$map": {"input": "$items", "as": "i",
                          "in": {"$multiply": ["$$i.quantity", "$$i.unit_price_cents"]}}}

MONGO_AGGREGATES: dict[str, dict[str, Any]] = {
    "users": {
        "rows": {"$sum": 1}, "sum_id": {"$sum": "$_id"},
        "min_created_ms": {"$min": "$created_at"}, "max_created_ms": {"$max": "$created_at"},
        **{f"tier_{t}": _cond_count("$tier", t) for t in TIERS},
    },
    "products": {
        "rows": {"$sum": 1}, "sum_id": {"$sum": "$_id"}, "sum_price_cents": {"$sum": "$price_cents"},
        "sum_stock": {"$sum": "$stock"}, "min_created_ms": {"$min": "$created_at"},
        "max_created_ms": {"$max": "$created_at"}, "max_updated_ms": {"$max": "$updated_at"},
    },
    "orders": {
        "rows": {"$sum": 1}, "sum_id": {"$sum": "$_id"}, "sum_user_id": {"$sum": "$user_id"},
        "sum_total_cents": {"$sum": "$total_cents"}, "sum_item_count": {"$sum": "$item_count"},
        "min_created_ms": {"$min": "$created_at"}, "max_created_ms": {"$max": "$created_at"},
        "max_updated_ms": {"$max": "$updated_at"},
        **{f"status_{s}": _cond_count("$status", s) for s in ORDER_STATUSES},
        # order_items aggregates, from the embedded arrays in the same scan
        "items__rows": {"$sum": {"$size": "$items"}},
        "items__sum_quantity": {"$sum": {"$sum": "$items.quantity"}},
        "items__sum_amount_cents": {"$sum": {"$sum": _LINE_AMOUNTS}},
        "items__sum_product_id": {"$sum": {"$sum": "$items.product_id"}},
    },
    "inventory_ledger": {
        "rows": {"$sum": 1}, "sum_id": {"$sum": "$_id"}, "sum_delta": {"$sum": "$delta"},
        "null_order_id": _cond_count("$order_id", None),
        **{f"reason_{r}": _cond_count("$reason", r) for r in LEDGER_REASONS},
        "min_created_ms": {"$min": "$created_at"}, "max_created_ms": {"$max": "$created_at"},
    },
}


def mongo_aggregates(settings: Settings, deep: bool) -> dict[str, Any]:
    with mongo_client(settings.mongo) as client:
        db = client[settings.mongo.database]
        tables: dict[str, dict[str, int | None]] = {}
        for coll, group in MONGO_AGGREGATES.items():
            docs = list(db[coll].aggregate([{"$group": {"_id": None, **group}}], allowDiskUse=True))
            values = {k: _to_int(v) for k, v in docs[0].items() if k != "_id"} if docs else {}
            if coll == "orders":
                tables["order_items"] = {k.removeprefix("items__"): values.pop(k, 0)
                                         for k in list(values) if k.startswith("items__")}
            tables[coll] = values
        checks = _mongo_invariants(db) if deep else {}
        return {"tables": tables, "deep": checks}


def _mongo_invariants(db: Any) -> dict[str, int]:
    sums = {d["_id"]: d["s"] for d in db.inventory_ledger.aggregate(
        [{"$group": {"_id": "$product_id", "s": {"$sum": "$delta"}}}], allowDiskUse=True)}
    stock = sum(1 for p in db.products.find({}, {"stock": 1}) if p["stock"] != sums.get(p["_id"], 0))
    bad = list(db.orders.aggregate([
        {"$match": {"$expr": {"$or": [{"$ne": ["$item_count", {"$size": "$items"}]},
                                      {"$ne": ["$total_cents", {"$sum": _LINE_AMOUNTS}]}]}}},
        {"$count": "n"}], allowDiskUse=True))
    return {"stock_mismatches": stock, "order_mismatches": bad[0]["n"] if bad else 0}


def invariant_checks(engine: str, settings: Settings) -> dict[str, int]:
    """Only the cross-table invariants (stock == ledger sum; order totals == its lines).
    Unlike the manifest aggregates, they must hold after any number of benchmark writes."""
    if engine == "mongo":
        with mongo_client(settings.mongo) as client:
            return _mongo_invariants(client[settings.mongo.database])
    conn, run = _sql_runner(engine, settings)
    try:
        return {name: int(run(sql)[0]) for name, sql in SQL_DEEP.items()}
    finally:
        conn.close()


def compare(expected: dict[str, dict[str, int]], actual: dict[str, dict[str, int | None]]) -> list[str]:
    problems = []
    for table, keys in expected.items():
        got = actual.get(table, {})
        for key, want in keys.items():
            have = got.get(key)
            if have != want:
                problems.append(f"{table}.{key}: expected {want}, found {have}")
    return problems


def verify_engine(engine: str, settings: Settings, manifest: dict[str, Any], deep: bool = False) -> dict[str, Any]:
    t0 = time.perf_counter()
    actual = mongo_aggregates(settings, deep) if engine == "mongo" else sql_aggregates(engine, settings, deep)
    problems = compare(manifest["tables"], actual["tables"])
    problems += [f"{name}: {n} rows violate the invariant" for name, n in actual["deep"].items() if n]
    return {
        "engine": engine,
        "ok": not problems,
        "deep": deep,
        "problems": problems,
        "invariants": actual["deep"],
        "duration_s": round(time.perf_counter() - t0, 3),
    }
