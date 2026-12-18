"""Wire encodings of generated columns.

CSV (PostgreSQL COPY ... FORMAT csv and MySQL LOAD DATA, byte-identical for both):
  * no header, ',' delimiter, '\n' line ends, UTF-8
  * strings always double-quoted, embedded quotes doubled; numbers bare
  * timestamps 'YYYY-MM-DD HH:MM:SS.mmm' in UTC (both loaders pin the session to UTC)
  * NULL is an empty unquoted field (only inventory_ledger.order_id is nullable)

BSON (MongoDB insert_many): documents shaped like the validators in
infra/schemas/mongo/schema.js; dates are BSON UTC datetimes with the same
millisecond values; orders embed their line items and a shipping sub-document.
"""

from __future__ import annotations

import numpy as np
import pyarrow as pa
import pyarrow.csv as pacsv
from bson import encode as bson_encode
from bson.datetime_ms import DatetimeMS
from polybench_common.domain import COLUMNS

from .tables import Columns, attributes_json

TIMESTAMP_COLUMNS = frozenset({"created_at", "updated_at"})
_CSV_OPTIONS = pacsv.WriteOptions(include_header=False, delimiter=",", quoting_style="needed")


def to_arrow(table: str, cols: Columns) -> pa.Table:
    arrays = []
    for name in COLUMNS[table]:
        value = cols[name]
        if name in TIMESTAMP_COLUMNS:
            arrays.append(pa.array(value, type=pa.timestamp("ms")))
        elif name == "attributes":
            arrays.append(attributes_json(value))
        elif table == "inventory_ledger" and name == "order_id":
            arrays.append(pa.array(value, type=pa.int64(), mask=value == 0))
        elif isinstance(value, np.ndarray):
            arrays.append(pa.array(value, type=pa.int64()))
        else:
            arrays.append(value)
    return pa.Table.from_arrays(arrays, names=list(COLUMNS[table]))


def to_csv(table: str, cols: Columns) -> bytes:
    sink = pa.BufferOutputStream()
    pacsv.write_csv(to_arrow(table, cols), sink, _CSV_OPTIONS)
    return sink.getvalue().to_pybytes()


def _dates(values: np.ndarray) -> list[DatetimeMS]:
    return [DatetimeMS(v) for v in values.tolist()]


def users_bson(cols: Columns) -> list[bytes]:
    return [
        bson_encode({"_id": i, "email": e, "full_name": n, "country_code": cc, "city": ci, "tier": t,
                     "created_at": c})
        for i, e, n, cc, ci, t, c in zip(
            cols["user_id"].tolist(), cols["email"].to_pylist(), cols["full_name"].to_pylist(),
            cols["country_code"].to_pylist(), cols["city"].to_pylist(), cols["tier"].to_pylist(),
            _dates(cols["created_at"]), strict=True)
    ]


def products_bson(cols: Columns) -> list[bytes]:
    return [
        bson_encode({"_id": i, "sku": s, "name": n, "category": cat, "brand": b, "price_cents": p,
                     "stock": st, "attributes": a, "description": d, "created_at": c, "updated_at": u})
        for i, s, n, cat, b, p, st, a, d, c, u in zip(
            cols["product_id"].tolist(), cols["sku"].to_pylist(), cols["name"].to_pylist(),
            cols["category"].to_pylist(), cols["brand"].to_pylist(), cols["price_cents"].tolist(),
            cols["stock"].tolist(), cols["attributes"], cols["description"].to_pylist(),
            _dates(cols["created_at"]), _dates(cols["updated_at"]), strict=True)
    ]


def orders_bson(orders: Columns, items: Columns) -> list[bytes]:
    line_no = items["line_no"].tolist()
    product_id = items["product_id"].tolist()
    quantity = items["quantity"].tolist()
    unit_price = items["unit_price_cents"].tolist()
    counts = orders["item_count"].tolist()
    docs: list[bytes] = []
    pos = 0
    for oid, uid, status, cur, pay, cnt, total, city, postal, country, created, updated in zip(
            orders["order_id"].tolist(), orders["user_id"].tolist(), orders["status"].to_pylist(),
            orders["currency"].to_pylist(), orders["payment_method"].to_pylist(), counts,
            orders["total_cents"].tolist(), orders["ship_city"].to_pylist(),
            orders["ship_postal_code"].to_pylist(), orders["ship_country"].to_pylist(),
            _dates(orders["created_at"]), _dates(orders["updated_at"]), strict=True):
        end = pos + cnt
        docs.append(bson_encode({
            "_id": oid, "user_id": uid, "status": status, "currency": cur, "payment_method": pay,
            "item_count": cnt, "total_cents": total,
            "shipping": {"city": city, "postal_code": postal, "country": country},
            "items": [{"line_no": line_no[i], "product_id": product_id[i], "quantity": quantity[i],
                       "unit_price_cents": unit_price[i]} for i in range(pos, end)],
            "created_at": created, "updated_at": updated,
        }))
        pos = end
    if pos != len(line_no):
        raise AssertionError("order line items do not match item_count")
    return docs


def ledger_bson(cols: Columns) -> list[bytes]:
    return [
        bson_encode({"_id": i, "product_id": p, "order_id": (o or None), "delta": d, "reason": r,
                     "created_at": c})
        for i, p, o, d, r, c in zip(
            cols["ledger_id"].tolist(), cols["product_id"].tolist(), cols["order_id"].tolist(),
            cols["delta"].tolist(), cols["reason"].to_pylist(), _dates(cols["created_at"]), strict=True)
    ]

