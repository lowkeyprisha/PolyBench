"""Pass 2: build the rows of one chunk of a table as columns.

Builders return a Columns mapping: numpy int64 arrays for integers and epoch-ms
timestamps, pyarrow string arrays for text, Python lists for nested values (product
attributes, order line items). Encoders (encode.py) turn the same columns into CSV
for PostgreSQL/MySQL or BSON for MongoDB, so every engine receives identical values.
"""

from __future__ import annotations

import json
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from polybench_common.domain import LEDGER_REASONS, ORDER_STATUSES, PAYMENT_METHODS, TIERS

from . import vocab
from .hashing import Stream, below, cumulative, hash64
from .model import (
    CITY_NAMES, COUNTRY_CODES, COUNTRY_CURRENCY, OrderCore, OrderModel, city_in_country, user_home,
    user_tier,
)
from .plan import REASON, Plan

Columns = dict[str, Any]

# ---- string tables as Arrow arrays (take() is the vectorized lookup) ---------------------
_A_COUNTRY = pa.array(COUNTRY_CODES)
_A_CURRENCY = pa.array(COUNTRY_CURRENCY)
_A_CITY = pa.array(CITY_NAMES)
_A_TIER = pa.array(TIERS)
_A_STATUS = pa.array(ORDER_STATUSES)
_A_PAYMENT = pa.array(PAYMENT_METHODS)
_A_REASON = pa.array(LEDGER_REASONS)

_POOLS = tuple(vocab.NAME_POOLS)
_POOL_OF_COUNTRY = np.asarray([_POOLS.index(c.names) for c in vocab.COUNTRIES], dtype=np.int64)


def _flat(groups: list[tuple[str, ...]]) -> tuple[pa.Array, np.ndarray, np.ndarray]:
    values = [v for g in groups for v in g]
    lengths = np.asarray([len(g) for g in groups], dtype=np.int64)
    return pa.array(values), np.concatenate([[0], np.cumsum(lengths)[:-1]]).astype(np.int64), lengths


_FIRST, _FIRST_OFF, _FIRST_LEN = _flat([vocab.NAME_POOLS[p][0] for p in _POOLS])
_LAST, _LAST_OFF, _LAST_LEN = _flat([vocab.NAME_POOLS[p][1] for p in _POOLS])
_FIRST_TOK = pa.array([vocab.email_token(n) for n in _FIRST.to_pylist()])
_LAST_TOK = pa.array([vocab.email_token(n) for n in _LAST.to_pylist()])

_GLOBAL_DOMAINS = pa.array([d for d, _ in vocab.GLOBAL_EMAIL_DOMAINS])
_GLOBAL_DOMAIN_CUM = cumulative([w for _, w in vocab.GLOBAL_EMAIL_DOMAINS])
_REGIONAL_DOMAINS = pa.array([vocab.regional_domain(c) for c in COUNTRY_CODES])
_DOMAIN_TOTAL = int(_GLOBAL_DOMAIN_CUM[-1]) + vocab.REGIONAL_EMAIL_WEIGHT

_CATS = vocab.CATEGORIES
_A_CATEGORY = pa.array([c.name for c in _CATS])
_A_CAT_CODE = pa.array([c.code for c in _CATS])
_BRAND, _BRAND_OFF, _BRAND_LEN = _flat([c.brands for c in _CATS])
_NOUN, _NOUN_OFF, _NOUN_LEN = _flat([c.nouns for c in _CATS])
_A_ADJ = pa.array(vocab.ADJECTIVES)
_A_MODEL_LETTER = pa.array(list(vocab.MODEL_LETTERS))
_MAX_ATTRS = max(len(c.attributes) for c in _CATS)


def _take(table: pa.Array, idx: np.ndarray) -> pa.Array:
    return table.take(pa.array(idx, type=pa.int64()))


def _str(ints: np.ndarray) -> pa.Array:
    return pc.cast(pa.array(ints, type=pa.int64()), pa.string())


# ---- users ---------------------------------------------------------------------------------
def users_chunk(plan: Plan, i0: int, i1: int) -> Columns:
    seed = plan.spec.seed
    ids = np.arange(i0 + 1, i1 + 1, dtype=np.int64)
    rank = np.asarray(plan.rank_of_id[i0:i1], dtype=np.int64)
    country, city = user_home(seed, rank)
    pool = _POOL_OF_COUNTRY[country]
    first = _FIRST_OFF[pool] + below(hash64(seed, Stream.USER_FIRST, rank), _FIRST_LEN[pool])
    last = _LAST_OFF[pool] + below(hash64(seed, Stream.USER_LAST, rank), _LAST_LEN[pool])

    r = below(hash64(seed, Stream.USER_DOMAIN, rank), _DOMAIN_TOTAL)
    regional = r >= _GLOBAL_DOMAIN_CUM[-1]
    global_idx = np.searchsorted(_GLOBAL_DOMAIN_CUM, np.minimum(r, _GLOBAL_DOMAIN_CUM[-1] - 1), side="right")
    domain = pc.if_else(pa.array(regional), _take(_REGIONAL_DOMAINS, country), _take(_GLOBAL_DOMAINS, global_idx))

    email = pc.binary_join_element_wise(_take(_FIRST_TOK, first), ".", _take(_LAST_TOK, last), _str(ids),
                                        "@", domain, "")
    # The join above puts "" between elements; the dot and @ are literal elements.
    full_name = pc.binary_join_element_wise(_take(_FIRST, first), _take(_LAST, last), " ")
    tier = user_tier(seed, rank, plan.spec.users)
    return {
        "user_id": ids,
        "email": email,
        "full_name": full_name,
        "country_code": _take(_A_COUNTRY, country),
        "city": _take(_A_CITY, city),
        "tier": _take(_A_TIER, tier),
        "created_at": np.asarray(plan.user_created[i0:i1], dtype=np.int64),
        "_tier_idx": tier,
    }


# ---- products ----------------------------------------------------------------------------------
def _attribute_value(spec: tuple[str, str, tuple], bits: int) -> Any:
    _, kind, options = spec
    if kind == "choice":
        return options[bits % len(options)]
    if kind == "range":
        lo, hi = options
        return lo + bits % (hi - lo + 1)
    if kind == "bool":
        return bool(bits & 1)
    raise ValueError(f"unknown attribute kind {kind!r}")


def products_chunk(plan: Plan, j0: int, j1: int) -> Columns:
    seed = plan.spec.seed
    j = np.arange(j0, j1, dtype=np.int64)
    ids = j + 1
    cat = np.asarray(plan.product_category[j0:j1], dtype=np.int64)
    brand = _take(_BRAND, _BRAND_OFF[cat] + below(hash64(seed, Stream.PRODUCT_BRAND, j), _BRAND_LEN[cat]))
    noun = _take(_NOUN, _NOUN_OFF[cat] + below(hash64(seed, Stream.PRODUCT_NOUN, j), _NOUN_LEN[cat]))
    adjective = _take(_A_ADJ, below(hash64(seed, Stream.PRODUCT_ADJECTIVE, j), len(vocab.ADJECTIVES)))
    letter = _take(_A_MODEL_LETTER, below(hash64(seed, Stream.PRODUCT_MODEL, j * 2), len(vocab.MODEL_LETTERS)))
    number = _str(100 + below(hash64(seed, Stream.PRODUCT_MODEL, j * 2 + 1), 900))
    model = pc.binary_join_element_wise(letter, number, "")
    name = pc.binary_join_element_wise(brand, adjective, noun, model, " ")
    sku = pc.binary_join_element_wise(_take(_A_CAT_CODE, cat), pc.utf8_lpad(_str(ids), width=8, padding="0"), "-")

    # Category-specific attributes and a templated description (small per-row Python;
    # products are ~1% of all rows).
    attr_bits = np.stack([hash64(seed, Stream.PRODUCT_ATTR, j * 16 + a) for a in range(_MAX_ATTRS)], axis=1)
    text_bits = np.stack([hash64(seed, Stream.PRODUCT_TEXT, j * 8 + t) for t in range(4)], axis=1)
    attr_bits = (attr_bits >> np.uint64(1)).astype(np.int64).tolist()  # 63-bit Python ints
    text_bits = (text_bits >> np.uint64(1)).astype(np.int64).tolist()
    names = name.to_pylist()
    attributes: list[dict[str, Any]] = []
    descriptions: list[str] = []
    for row, c in enumerate(cat.tolist()):
        category = _CATS[c]
        attributes.append({spec[0]: _attribute_value(spec, attr_bits[row][a])
                           for a, spec in enumerate(category.attributes)})
        t = text_bits[row]
        nf = len(category.features)
        f1 = t[1] % nf
        f2 = (f1 + 1 + t[2] % (nf - 1)) % nf
        descriptions.append(f"{names[row]}. {vocab.OPENERS[t[0] % len(vocab.OPENERS)]} "
                            f"{category.features[f1]} {category.features[f2]} "
                            f"{vocab.CLOSERS[t[3] % len(vocab.CLOSERS)]}")
    return {
        "product_id": ids,
        "sku": sku,
        "name": name,
        "category": _take(_A_CATEGORY, cat),
        "brand": brand,
        "price_cents": np.asarray(plan.product_price[j0:j1], dtype=np.int64),
        "stock": np.asarray(plan.product_stock[j0:j1], dtype=np.int64),
        "attributes": attributes,
        "description": pa.array(descriptions, type=pa.string()),
        "created_at": np.asarray(plan.product_created[j0:j1], dtype=np.int64),
        "updated_at": np.asarray(plan.product_updated[j0:j1], dtype=np.int64),
    }


def attributes_json(attributes: list[dict[str, Any]]) -> pa.Array:
    return pa.array([json.dumps(a, separators=(",", ":"), ensure_ascii=False) for a in attributes],
                    type=pa.string())


# ---- orders ---------------------------------------------------------------------------------
_POSTAL_SHIFT = 6  # bits of the hash consumed per postal-code character (<= 10 characters)


def postal_codes(seed: int, k: np.ndarray, country: np.ndarray) -> pa.Array:
    """Per-country postal-code formats (US 5 digits, GB 'SW1A 1AA'-like, BR '01310-100', ...)."""
    bits = hash64(seed, Stream.ORDER_POSTAL, k)
    pieces, positions = [], []
    for ci in np.unique(country):
        mask = np.flatnonzero(country == ci)
        pattern = vocab.COUNTRIES[ci].postal
        b = bits[mask]
        chars = np.empty((mask.size, len(pattern)), dtype=np.uint8)
        for pos, ch in enumerate(pattern):
            v = (b >> np.uint64(_POSTAL_SHIFT * pos)) & np.uint64(63)
            if ch == "#":
                chars[:, pos] = 48 + (v % np.uint64(10)).astype(np.uint8)
            elif ch == "@":
                chars[:, pos] = 65 + (v % np.uint64(26)).astype(np.uint8)
            else:
                chars[:, pos] = ord(ch)
        pieces.append(pa.array(chars.view(f"S{len(pattern)}").ravel(), type=pa.binary()).cast(pa.string()))
        positions.append(mask)
    merged = pa.concat_arrays(pieces) if pieces else pa.array([], type=pa.string())
    order = np.argsort(np.concatenate(positions) if positions else np.zeros(0, dtype=np.int64), kind="stable")
    return merged.take(pa.array(order, type=pa.int64()))


def orders_chunk(plan: Plan, model: OrderModel, block: int) -> tuple[Columns, Columns, OrderCore]:
    """(orders columns, order_items columns, numeric core) of one order block."""
    seed = plan.spec.seed
    k0 = block * plan.layout.orders_per_block
    core = model.core(k0, min(plan.spec.orders, k0 + plan.layout.orders_per_block))
    k = core.k
    country, home_city = user_home(seed, core.user_rank)
    away = below(hash64(seed, Stream.ORDER_SHIP_AWAY, k), 1000) < 100  # 10% ship to another city
    ship_city = home_city.copy()
    if away.any():
        ship_city[away] = city_in_country(hash64(seed, Stream.ORDER_SHIP_CITY, k[away]), country[away])
    orders = {
        "order_id": core.order_id,
        "user_id": np.asarray(plan.id_of_rank, dtype=np.int64)[core.user_rank],
        "status": _take(_A_STATUS, core.status),
        "currency": _take(_A_CURRENCY, country),
        "payment_method": _take(_A_PAYMENT, core.payment),
        "item_count": core.item_count,
        "total_cents": core.total,
        "ship_city": _take(_A_CITY, ship_city),
        "ship_postal_code": postal_codes(seed, k, country),
        "ship_country": _take(_A_COUNTRY, country),
        "created_at": core.created,
        "updated_at": core.updated,
        "_status_idx": core.status,
    }
    items = {
        "order_id": core.order_id[core.line_order],
        "line_no": core.line_no,
        "product_id": core.product_index + 1,
        "quantity": core.qty,
        "unit_price_cents": core.unit_price,
    }
    return orders, items, core


# ---- inventory ledger ---------------------------------------------------------------------
def ledger_initial_chunk(plan: Plan, j0: int, j1: int) -> Columns:
    """Opening balances: one 'initial' event per product at its catalog creation time."""
    n = j1 - j0
    ids = np.arange(j0 + 1, j1 + 1, dtype=np.int64)
    return _ledger_columns(ids, ids.copy(), np.zeros(n, dtype=np.int64),
                           np.asarray(plan.product_initial[j0:j1], dtype=np.int64),
                           np.full(n, REASON["initial"], dtype=np.int64),
                           np.asarray(plan.product_created[j0:j1], dtype=np.int64))


def ledger_block_chunk(plan: Plan, model: OrderModel, block: int) -> Columns:
    """Block b's sales merged with the returns/restocks/adjustments of its time bucket."""
    k0 = block * plan.layout.orders_per_block
    core = model.core(k0, min(plan.spec.orders, k0 + plan.layout.orders_per_block))
    sale = core.sale_line_mask()
    s_order = core.order_id[core.line_order[sale]]
    e0, e1 = int(plan.ext_start[block]), int(plan.ext_start[block + 1])
    ns = s_order.size
    time = np.concatenate([core.created[core.line_order[sale]], np.asarray(plan.ext_time[e0:e1])])
    kind = np.concatenate([np.zeros(ns, dtype=np.int64), np.asarray(plan.ext_kind[e0:e1])])
    a = np.concatenate([s_order, np.asarray(plan.ext_a[e0:e1])])
    b = np.concatenate([core.line_no[sale], np.asarray(plan.ext_b[e0:e1])])
    product_id = np.concatenate([core.product_index[sale] + 1, np.asarray(plan.ext_product_id[e0:e1])])
    order_id = np.concatenate([s_order, np.asarray(plan.ext_order_id[e0:e1])])
    delta = np.concatenate([-core.qty[sale], np.asarray(plan.ext_delta[e0:e1])])
    reason = np.concatenate([np.full(ns, REASON["sale"], dtype=np.int64), np.asarray(plan.ext_reason[e0:e1])])
    order = np.lexsort((b, a, kind, time))
    if order.size != int(plan.block_sale_lines[block]) + (e1 - e0):
        raise AssertionError(f"ledger block {block}: event count differs from the plan")
    base = int(plan.ledger_base[block])
    ids = np.arange(base + 1, base + 1 + order.size, dtype=np.int64)
    return _ledger_columns(ids, product_id[order], order_id[order], delta[order], reason[order], time[order])


def _ledger_columns(ids, product_id, order_id, delta, reason, created) -> Columns:
    return {
        "ledger_id": ids,
        "product_id": product_id,
        "order_id": order_id,  # 0 encodes NULL (no order: opening balance, restock, adjustment)
        "delta": delta,
        "reason": _take(_A_REASON, reason),
        "created_at": created,
        "_reason_idx": reason,
    }


# ---- per-chunk aggregates, comparable with the plan manifest ------------------------------
def table_checks(table: str, cols: Columns) -> dict[str, int]:
    """Aggregates with the manifest's key names: sum_*/rows/counts add up, min_*/max_* fold."""
    if table == "users":
        tiers = np.bincount(cols["_tier_idx"], minlength=len(TIERS))
        return {"rows": int(cols["user_id"].size), "sum_id": int(cols["user_id"].sum()),
                "min_created_ms": int(cols["created_at"].min()), "max_created_ms": int(cols["created_at"].max()),
                **{f"tier_{t}": int(tiers[i]) for i, t in enumerate(TIERS)}}
    if table == "products":
        return {"rows": int(cols["product_id"].size), "sum_id": int(cols["product_id"].sum()),
                "sum_price_cents": int(cols["price_cents"].sum()), "sum_stock": int(cols["stock"].sum()),
                "min_created_ms": int(cols["created_at"].min()), "max_created_ms": int(cols["created_at"].max()),
                "max_updated_ms": int(cols["updated_at"].max())}
    if table == "orders":
        status = np.bincount(cols["_status_idx"], minlength=len(ORDER_STATUSES))
        return {"rows": int(cols["order_id"].size), "sum_id": int(cols["order_id"].sum()),
                "sum_user_id": int(cols["user_id"].sum()), "sum_total_cents": int(cols["total_cents"].sum()),
                "sum_item_count": int(cols["item_count"].sum()),
                "min_created_ms": int(cols["created_at"].min()), "max_created_ms": int(cols["created_at"].max()),
                "max_updated_ms": int(cols["updated_at"].max()),
                **{f"status_{s}": int(status[i]) for i, s in enumerate(ORDER_STATUSES)}}
    if table == "order_items":
        return {"rows": int(cols["order_id"].size), "sum_quantity": int(cols["quantity"].sum()),
                "sum_amount_cents": int((cols["quantity"] * cols["unit_price_cents"]).sum()),
                "sum_product_id": int(cols["product_id"].sum())}
    if table == "inventory_ledger":
        reasons = np.bincount(cols["_reason_idx"], minlength=len(LEDGER_REASONS))
        return {"rows": int(cols["ledger_id"].size), "sum_id": int(cols["ledger_id"].sum()),
                "sum_delta": int(cols["delta"].sum()), "null_order_id": int((cols["order_id"] == 0).sum()),
                **{f"reason_{r}": int(reasons[i]) for i, r in enumerate(LEDGER_REASONS)},
                "min_created_ms": int(cols["created_at"].min()), "max_created_ms": int(cols["created_at"].max())}
    raise ValueError(f"unknown table {table!r}")


def fold_checks(acc: dict[str, int], part: dict[str, int]) -> dict[str, int]:
    for key, value in part.items():
        if key not in acc:
            acc[key] = value
        elif key.startswith("min_"):
            acc[key] = min(acc[key], value)
        elif key.startswith("max_"):
            acc[key] = max(acc[key], value)
        else:
            acc[key] += value
    return acc
