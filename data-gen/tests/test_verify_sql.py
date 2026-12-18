"""The verifier's portable SQL, executed by a real SQL engine (SQLite) over the generated rows.

PostgreSQL and MySQL run the same statements; SQLite proves that the expressions
compute exactly the manifest's quantities and that tampering is detected.
"""

from __future__ import annotations

import sqlite3

import pyarrow.compute as pc
import pytest
from polybench_common.domain import COLUMNS

from datagen.verify import SQL_AGGREGATES, SQL_DEEP, _to_int, compare


@pytest.fixture()
def db(dataset):
    conn = sqlite3.connect(":memory:")
    for table, cols in COLUMNS.items():
        conn.execute(f"CREATE TABLE {table} ({', '.join(cols)})")
        arrow = dataset.tables[table]
        columns = []
        for c in cols:
            arr = arrow.column(c)
            if str(arr.type).startswith("timestamp"):
                arr = pc.cast(arr, "int64")  # epoch ms, as _to_int returns for DATETIME/TIMESTAMPTZ
            columns.append(arr.to_pylist())
        conn.executemany(f"INSERT INTO {table} VALUES ({', '.join('?' * len(cols))})", zip(*columns, strict=True))
    yield conn
    conn.close()


def aggregates(conn) -> dict:
    out = {}
    for table, exprs in SQL_AGGREGATES.items():
        row = conn.execute(f"SELECT {', '.join(e for _, e in exprs)} FROM {table}").fetchone()
        out[table] = {k: _to_int(v) for (k, _), v in zip(exprs, row, strict=True)}
    return out


def deep(conn) -> dict:
    return {name: conn.execute(sql).fetchone()[0] for name, sql in SQL_DEEP.items()}


def test_sql_aggregates_equal_manifest(db, dataset):
    assert compare(dataset.plan.manifest["tables"], aggregates(db)) == []
    assert deep(db) == {"stock_mismatches": 0, "order_mismatches": 0}


def test_every_manifest_key_is_queried(dataset):
    for table, keys in dataset.plan.manifest["tables"].items():
        assert set(keys) == {k for k, _ in SQL_AGGREGATES[table]}, table


def test_missing_row_is_detected(db, dataset):
    db.execute("DELETE FROM order_items WHERE order_id = 17 AND line_no = 1")
    problems = compare(dataset.plan.manifest["tables"], aggregates(db))
    assert any(p.startswith("order_items.rows") for p in problems)
    assert deep(db)["order_mismatches"] == 1


def test_changed_value_is_detected(db, dataset):
    db.execute("UPDATE products SET stock = stock + 1 WHERE product_id = 3")
    assert any(p.startswith("products.sum_stock") for p in compare(dataset.plan.manifest["tables"], aggregates(db)))
    assert deep(db)["stock_mismatches"] == 1


def test_shifted_timestamp_is_detected(db, dataset):
    db.execute("UPDATE inventory_ledger SET created_at = created_at - 3600000 WHERE ledger_id = 1")
    problems = compare(dataset.plan.manifest["tables"], aggregates(db))
    assert problems == [f"inventory_ledger.min_created_ms: expected "
                        f"{dataset.plan.manifest['tables']['inventory_ledger']['min_created_ms']}, "
                        f"found {dataset.plan.manifest['tables']['inventory_ledger']['min_created_ms'] - 3600000}"]


def test_datetime_conversion():
    from datetime import UTC, datetime

    assert _to_int(datetime(2024, 1, 1)) == 1704067200000                 # MySQL DATETIME (naive UTC)
    assert _to_int(datetime(2024, 1, 1, tzinfo=UTC)) == 1704067200000     # PostgreSQL TIMESTAMPTZ
    assert _to_int(None) is None
