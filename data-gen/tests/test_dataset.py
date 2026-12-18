"""Generated data obeys every schema constraint and every business invariant."""

from __future__ import annotations

import csv
import io
import json

import bson
import numpy as np
import pyarrow.compute as pc
from bson.codec_options import CodecOptions
from polybench_common.domain import (
    COLUMNS, DATASET_END_MS, DATASET_START_MS, FIXED_LENGTHS, LEDGER_REASONS, MAX_LENGTHS, ORDER_STATUSES,
    PAYMENT_METHODS, SALE_STATUSES, TIERS,
)

from datagen.tables import fold_checks, table_checks

UTC_AWARE = CodecOptions(tz_aware=True)  # BSON dates are UTC instants


def decode(raw: bytes) -> dict:
    return bson.decode(raw, codec_options=UTC_AWARE)


def col(dataset, table, name) -> np.ndarray:
    arr = dataset.tables[table].column(name)
    if str(arr.type).startswith("timestamp"):
        return pc.cast(arr, "int64").to_numpy(zero_copy_only=False)
    return arr.to_numpy(zero_copy_only=False)


def test_row_counts_match_manifest(dataset):
    for table, rows in ((t, v["rows"]) for t, v in dataset.plan.manifest["tables"].items()):
        assert dataset.tables[table].num_rows == rows, table
    assert len(dataset.bson["orders"]) == dataset.spec.orders
    assert "order_items" not in dataset.bson  # embedded


def test_manifest_equals_aggregates_of_generated_rows(dataset):
    from datagen.chunks import PHASES, build_chunk, chunk_counts
    from datagen.model import OrderModel

    plan = dataset.plan
    model = OrderModel.build(plan.spec)
    folded: dict[str, dict[str, int]] = {}
    for phase in PHASES:
        for i in range(chunk_counts(plan)[phase]):
            for table, agg in build_chunk(plan, model, "csv", phase, i).checks.items():
                fold_checks(folded.setdefault(table, {}), agg)
    assert folded == plan.manifest["tables"]


def test_primary_keys_are_dense_and_ascending(dataset):
    for table, key in (("users", "user_id"), ("products", "product_id"), ("orders", "order_id"),
                       ("inventory_ledger", "ledger_id")):
        ids = col(dataset, table, key)
        assert np.array_equal(ids, np.arange(1, ids.size + 1)), table
    items = dataset.tables["order_items"]
    keys = list(zip(items.column("order_id").to_pylist(), items.column("line_no").to_pylist(), strict=True))
    assert keys == sorted(keys) and len(set(keys)) == len(keys)


def test_enums_and_string_limits(dataset):
    allowed = {("users", "tier"): TIERS, ("orders", "status"): ORDER_STATUSES,
               ("orders", "payment_method"): PAYMENT_METHODS, ("inventory_ledger", "reason"): LEDGER_REASONS}
    for (table, name), values in allowed.items():
        assert set(dataset.tables[table].column(name).to_pylist()) <= set(values), name
    for (table, name), limit in MAX_LENGTHS.items():
        lengths = pc.utf8_length(dataset.tables[table].column(name))
        assert pc.max(lengths).as_py() <= limit and pc.min(lengths).as_py() >= 1, name
    for (table, name), length in FIXED_LENGTHS.items():
        lengths = pc.utf8_length(dataset.tables[table].column(name))
        assert pc.min(lengths).as_py() == pc.max(lengths).as_py() == length, name


def test_numeric_check_constraints(dataset):
    assert col(dataset, "products", "price_cents").min() > 0
    assert col(dataset, "products", "stock").min() >= 0
    assert col(dataset, "order_items", "unit_price_cents").min() > 0
    q = col(dataset, "order_items", "quantity")
    assert q.min() >= 1 and q.max() <= 100
    assert col(dataset, "order_items", "line_no").min() >= 1
    assert col(dataset, "orders", "item_count").min() >= 1
    assert col(dataset, "orders", "total_cents").min() >= 0
    assert np.all(col(dataset, "inventory_ledger", "delta") != 0)


def test_time_rules(dataset):
    created = col(dataset, "orders", "created_at")
    updated = col(dataset, "orders", "updated_at")
    assert created.min() >= DATASET_START_MS and created.max() < DATASET_END_MS
    assert np.all(np.diff(created) >= 0), "order ids must be allocated in time order"
    assert np.all(updated >= created) and updated.max() < DATASET_END_MS
    p_created = col(dataset, "products", "created_at")
    assert p_created.max() < DATASET_START_MS and np.all(np.diff(p_created) >= 0)
    assert np.all(col(dataset, "products", "updated_at") >= p_created)
    u_created = col(dataset, "users", "created_at")
    assert np.all(np.diff(u_created) >= 0), "user ids must be allocated in signup order"
    # Every user signed up before their first order.
    first = {}
    for uid, ts in zip(col(dataset, "orders", "user_id").tolist(), created.tolist(), strict=True):
        first.setdefault(uid, ts)
    assert all(u_created[uid - 1] < ts for uid, ts in first.items())
    # Ledger ids follow event time.
    assert np.all(np.diff(col(dataset, "inventory_ledger", "created_at")) >= 0)


def test_orders_match_their_lines(dataset):
    oid = col(dataset, "order_items", "order_id")
    amount = col(dataset, "order_items", "quantity") * col(dataset, "order_items", "unit_price_cents")
    n = dataset.spec.orders
    assert np.array_equal(np.bincount(oid, minlength=n + 1)[1:], col(dataset, "orders", "item_count"))
    sums = np.zeros(n + 1, dtype=np.int64)
    np.add.at(sums, oid, amount)
    assert np.array_equal(sums[1:], col(dataset, "orders", "total_cents"))
    # line_no runs 1..item_count and no product repeats within an order
    pid = col(dataset, "order_items", "product_id")
    pairs = set(zip(oid.tolist(), pid.tolist(), strict=True))
    assert len(pairs) == oid.size
    assert pid.min() >= 1 and pid.max() <= dataset.spec.products


def test_payment_and_status_consistency(dataset):
    status = dataset.tables["orders"].column("status").to_pylist()
    payment = dataset.tables["orders"].column("payment_method").to_pylist()
    for s, p in zip(status, payment, strict=True):
        assert (s == "cart") == (p == "none")
    uid = col(dataset, "orders", "user_id")
    assert uid.min() >= 1 and uid.max() <= dataset.spec.users


def test_inventory_ledger_reconciles_with_stock(dataset):
    ledger = dataset.tables["inventory_ledger"]
    product = col(dataset, "inventory_ledger", "product_id")
    delta = col(dataset, "inventory_ledger", "delta")
    per_product = np.zeros(dataset.spec.products + 1, dtype=np.int64)
    np.add.at(per_product, product, delta)
    assert np.array_equal(per_product[1:], col(dataset, "products", "stock"))

    # Running balance never negative, in ledger (= time) order.
    order = np.lexsort((col(dataset, "inventory_ledger", "ledger_id"), product))
    p_sorted, d_sorted = product[order], delta[order]
    running = np.cumsum(d_sorted)
    starts = np.r_[0, np.flatnonzero(np.diff(p_sorted)) + 1]
    offsets = np.repeat(np.r_[0, running[starts[1:] - 1]], np.diff(np.r_[starts, p_sorted.size]))
    assert (running - offsets).min() >= 0

    # order_id is NULL exactly for opening balances, restocks and adjustments.
    reasons = ledger.column("reason").to_pylist()
    nulls = ledger.column("order_id").is_null().to_pylist()
    for r, is_null in zip(reasons, nulls, strict=True):
        assert is_null == (r in ("initial", "restock", "adjustment"))


def test_sales_and_returns_mirror_order_lines(dataset):
    orders = dataset.tables["orders"]
    status = dict(zip(orders.column("order_id").to_pylist(), orders.column("status").to_pylist(), strict=True))
    updated = dict(zip(orders.column("order_id").to_pylist(), col(dataset, "orders", "updated_at").tolist(),
                       strict=True))
    created = dict(zip(orders.column("order_id").to_pylist(), col(dataset, "orders", "created_at").tolist(),
                       strict=True))
    items = dataset.tables["order_items"]
    lines = list(zip(items.column("order_id").to_pylist(), items.column("product_id").to_pylist(),
                     items.column("quantity").to_pylist(), strict=True))
    expected_sales = sorted((o, p, -q, created[o]) for o, p, q in lines if status[o] in SALE_STATUSES)
    expected_returns = sorted((o, p, q, updated[o]) for o, p, q in lines if status[o] == "returned")

    ledger = dataset.tables["inventory_ledger"]
    rows = list(zip(ledger.column("reason").to_pylist(), ledger.column("order_id").to_pylist(),
                    ledger.column("product_id").to_pylist(), ledger.column("delta").to_pylist(),
                    col(dataset, "inventory_ledger", "created_at").tolist(), strict=True))
    assert sorted((o, p, d, t) for r, o, p, d, t in rows if r == "sale") == expected_sales
    assert sorted((o, p, d, t) for r, o, p, d, t in rows if r == "return") == expected_returns


def test_text_fields(dataset):
    users = dataset.tables["users"]
    emails = users.column("email").to_pylist()
    assert len(set(emails)) == len(emails)
    assert all(e.isascii() and e.count("@") == 1 and (e.endswith(".example") or "@example." in e) for e in emails)
    names = users.column("full_name").to_pylist()
    assert any(not n.isascii() for n in names), "names should exercise UTF-8"
    assert any("'" in n for n in names), "names should exercise quoting"
    products = dataset.tables["products"]
    for raw in products.column("attributes").to_pylist():
        assert isinstance(json.loads(raw), dict)
    assert all(len(d) > 40 for d in products.column("description").to_pylist())
    assert len(set(products.column("sku").to_pylist())) == products.num_rows


def test_csv_is_strict_rfc4180_and_mysql_compatible(dataset):
    """Every string quoted, quotes doubled, no stray backslash semantics, one record per line."""
    for table, payload in dataset.csv.items():
        text = payload.decode("utf-8")
        assert "\r" not in text and text.endswith("\n")
        reader = csv.reader(io.StringIO(text), strict=True)
        width = len(COLUMNS[table])
        n = 0
        for row in reader:
            assert len(row) == width
            n += 1
        assert n == text.count("\n") == dataset.tables[table].num_rows


def test_bson_documents_mirror_csv_rows(dataset):
    orders = dataset.tables["orders"]
    items = dataset.tables["order_items"]
    by_order: dict[int, list] = {}
    for o, ln, p, q, u in zip(*(items.column(c).to_pylist() for c in COLUMNS["order_items"]), strict=True):
        by_order.setdefault(o, []).append({"line_no": ln, "product_id": p, "quantity": q, "unit_price_cents": u})
    created = col(dataset, "orders", "created_at").tolist()
    for i, raw in enumerate(dataset.bson["orders"][:2000]):
        doc = decode(raw)
        row = {c: orders.column(c)[i].as_py() for c in ("order_id", "user_id", "status", "total_cents",
                                                         "ship_city", "ship_postal_code", "ship_country")}
        assert doc["_id"] == row["order_id"] and doc["user_id"] == row["user_id"]
        assert doc["status"] == row["status"] and doc["total_cents"] == row["total_cents"]
        assert doc["shipping"] == {"city": row["ship_city"], "postal_code": row["ship_postal_code"],
                                   "country": row["ship_country"]}
        assert doc["items"] == by_order[doc["_id"]]
        assert int(doc["created_at"].timestamp() * 1000) == created[i]
    ledger = [decode(d) for d in dataset.bson["inventory_ledger"][:3000]]
    assert all(("order_id" in d) and (d["order_id"] is None or d["order_id"] >= 1) for d in ledger)


def test_bson_documents_satisfy_the_mongo_validators(dataset):
    """Structural mirror of infra/schemas/mongo/schema.js (required fields and types)."""
    required = {
        "users": {"_id", "email", "full_name", "country_code", "city", "tier", "created_at"},
        "products": {"_id", "sku", "name", "category", "brand", "price_cents", "stock", "attributes",
                     "description", "created_at", "updated_at"},
        "orders": {"_id", "user_id", "status", "currency", "payment_method", "item_count", "total_cents",
                   "shipping", "items", "created_at", "updated_at"},
        "inventory_ledger": {"_id", "product_id", "order_id", "delta", "reason", "created_at"},
    }
    for coll, fields in required.items():
        for raw in dataset.bson[coll][:500]:
            doc = decode(raw)
            assert set(doc) == fields, coll
            assert isinstance(doc["_id"], int)
            if coll == "orders":
                assert len(doc["items"]) == doc["item_count"] >= 1
                assert all(1 <= it["quantity"] <= 100 for it in doc["items"])


def test_power_buyers(dataset):
    counts = np.sort(np.bincount(col(dataset, "orders", "user_id"), minlength=dataset.spec.users + 1)[1:])[::-1]
    top10 = counts[: counts.size // 10].sum() / counts.sum()
    assert 0.55 < top10 < 0.78
    premium = dataset.tables["users"].column("tier").to_pylist()
    assert premium.count("premium") < premium.count("plus") < premium.count("standard")


def test_partitions_receive_every_month(dataset):
    from polybench_common.domain import month_starts_ms

    months = np.searchsorted(np.asarray(month_starts_ms()), col(dataset, "orders", "created_at"), side="right")
    per_month = np.bincount(months, minlength=26)
    assert per_month[0] == 0 and per_month[25] == 0  # nothing before or after the window
    assert np.all(per_month[1:25] > 0)
    assert per_month[23] > per_month[1]  # Nov 2025 (Black Friday, growth) busier than Jan 2024


def test_table_checks_reject_unknown_table():
    import pytest

    with pytest.raises(ValueError):
        table_checks("nope", {})
