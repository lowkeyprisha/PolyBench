"""Pass 1: the dataset plan.

A few facts about each entity depend on ALL orders, not on the entity alone:

  users      signup time precedes the user's first order; user ids are assigned in
             signup order (as an auto-increment would), so rank -> id needs every user
  products   final stock = the inventory ledger's running total, so it needs the
             quantity sold and returned over 24 months
  ledger     ids are in event-time order across sales, returns, restocks and
             adjustments, so each block needs the event count of all earlier blocks

The plan scans the numeric order core once (parallel, no strings), derives those
facts, and records them in compact arrays that pass 2 memory-maps. It also computes
the manifest: exact aggregates of every table (row counts, id/amount sums, status and
reason counts, time bounds) that loaders cross-check and `verify` compares against
each loaded database.

Memory: O(users + products + returns) int64, about 50 MB at scale 1.0.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
from polybench_common.domain import (
    DATASET_END_MS, DATASET_START_MS, LEDGER_REASONS, ORDER_STATUSES, TIERS,
)

from .hashing import Stream, below, hash64, zipf_rank
from .model import (
    RETURNED, SIGNUP_LAG_MAX, SIGNUP_START_MS, OrderModel, product_created, product_static, user_tier,
)
from .spec import DatasetSpec
from .timeline import DAY_MS, order_times

I64_MAX = np.iinfo(np.int64).max
I64_MIN = np.iinfo(np.int64).min

REASON = {name: i for i, name in enumerate(LEDGER_REASONS)}
# Event kinds order simultaneous ledger events: sale < return < restock < adjustment.
KIND_SALE, KIND_RETURN, KIND_RESTOCK, KIND_ADJUST = 0, 1, 2, 3
MAX_RESTOCKS = 2000


@dataclass(frozen=True)
class Layout:
    """How rows are grouped into load transactions. Never changes the data itself."""

    users_per_chunk: int
    products_per_chunk: int
    orders_per_block: int
    ledger_initial_per_chunk: int

    @classmethod
    def from_batch_rows(cls, batch_rows: int) -> Layout:
        if batch_rows < 1000:
            raise ValueError("batch_rows must be at least 1000")
        # An order is ~3.4 rows (itself + 2.37 lines on average), a product row ~5x
        # wider than the others: every transaction carries roughly batch_rows rows.
        return cls(users_per_chunk=batch_rows, products_per_chunk=max(200, batch_rows // 5),
                   orders_per_block=max(300, batch_rows * 10 // 34), ledger_initial_per_chunk=batch_rows)


@dataclass
class ScanResult:
    """Partial aggregates of a contiguous range of order blocks (pass 1 output)."""

    block_lo: int
    block_hi: int
    first_order_by_rank: np.ndarray
    orders_by_rank: np.ndarray
    sold: np.ndarray
    returned: np.ndarray
    last_event: np.ndarray
    blocks: dict[str, np.ndarray]
    returns: dict[str, np.ndarray]


BLOCK_FIELDS = ("first_time", "lines", "sale_lines", "sum_total", "sum_item_count", "sum_quantity",
                "sum_amount", "sum_product_id", "min_created", "max_created", "max_updated",
                "max_sale_time") + tuple(f"status_{s}" for s in ORDER_STATUSES)


def scan_blocks(spec: DatasetSpec, layout: Layout, block_lo: int, block_hi: int,
                model: OrderModel | None = None) -> ScanResult:
    """Pass 1 over order blocks [block_lo, block_hi): numeric core only."""
    model = model or OrderModel.build(spec)
    nb = block_hi - block_lo
    first = np.full(spec.users, I64_MAX, dtype=np.int64)
    counts = np.zeros(spec.users, dtype=np.int64)
    sold = np.zeros(spec.products, dtype=np.int64)
    returned = np.zeros(spec.products, dtype=np.int64)
    last_event = np.full(spec.products, I64_MIN, dtype=np.int64)
    blocks = {name: np.zeros(nb, dtype=np.int64) for name in BLOCK_FIELDS}
    ret_parts: list[dict[str, np.ndarray]] = []

    for i, b in enumerate(range(block_lo, block_hi)):
        k0 = b * layout.orders_per_block
        k1 = min(spec.orders, k0 + layout.orders_per_block)
        c = model.core(k0, k1)
        np.minimum.at(first, c.user_rank, c.created)
        counts += np.bincount(c.user_rank, minlength=spec.users)

        sale = c.sale_line_mask()
        line_time = c.created[c.line_order]
        np.add.at(sold, c.product_index[sale], c.qty[sale])
        np.maximum.at(last_event, c.product_index[sale], line_time[sale])

        ret_line = (c.status == RETURNED)[c.line_order]
        if ret_line.any():
            ret_time = c.updated[c.line_order[ret_line]]
            np.add.at(returned, c.product_index[ret_line], c.qty[ret_line])
            np.maximum.at(last_event, c.product_index[ret_line], ret_time)
            ret_parts.append({
                "time": ret_time,
                "order_id": c.order_id[c.line_order[ret_line]],
                "line_no": c.line_no[ret_line],
                "product_index": c.product_index[ret_line],
                "qty": c.qty[ret_line],
            })

        blocks["first_time"][i] = c.created[0]
        blocks["lines"][i] = c.line_no.size
        blocks["sale_lines"][i] = int(sale.sum())
        blocks["sum_total"][i] = c.total.sum()
        blocks["sum_item_count"][i] = c.item_count.sum()
        blocks["sum_quantity"][i] = c.qty.sum()
        blocks["sum_amount"][i] = c.amount.sum()
        blocks["sum_product_id"][i] = (c.product_index + 1).sum()
        blocks["min_created"][i] = c.created.min()
        blocks["max_created"][i] = c.created.max()
        blocks["max_updated"][i] = c.updated.max()
        blocks["max_sale_time"][i] = line_time[sale].max() if sale.any() else I64_MIN
        status_counts = np.bincount(c.status, minlength=len(ORDER_STATUSES))
        for si, s in enumerate(ORDER_STATUSES):
            blocks[f"status_{s}"][i] = status_counts[si]

    keys = ("time", "order_id", "line_no", "product_index", "qty")
    returns = {key: (np.concatenate([p[key] for p in ret_parts]) if ret_parts
                     else np.zeros(0, dtype=np.int64)) for key in keys}
    return ScanResult(block_lo, block_hi, first, counts, sold, returned, last_event, blocks, returns)


# Arrays persisted for pass 2 (memory-mapped by worker processes).
PLAN_ARRAYS = (
    "rank_of_id", "id_of_rank", "user_created",
    "product_category", "product_price", "product_created", "product_initial", "product_stock",
    "product_updated",
    "ext_time", "ext_kind", "ext_a", "ext_b", "ext_product_id", "ext_order_id", "ext_delta", "ext_reason",
    "block_first_time", "block_sale_lines", "ext_start", "ledger_base",
)


@dataclass
class Plan:
    spec: DatasetSpec
    layout: Layout
    arrays: dict[str, np.ndarray]
    manifest: dict[str, Any]
    timings: dict[str, float] = field(default_factory=dict)

    @property
    def n_blocks(self) -> int:
        return int(self.arrays["block_first_time"].size)

    @property
    def fingerprint(self) -> str:
        return manifest_fingerprint(self.manifest)

    def __getattr__(self, name: str) -> np.ndarray:
        arrays = self.__dict__.get("arrays")
        if arrays is not None and name in arrays:
            return arrays[name]
        raise AttributeError(name)

    def save(self, directory: Path) -> Path:
        directory.mkdir(parents=True, exist_ok=True)
        for name in PLAN_ARRAYS:
            np.save(directory / f"{name}.npy", np.ascontiguousarray(self.arrays[name]), allow_pickle=False)
        meta = {"spec": self.spec.to_dict(), "layout": self.layout.__dict__, "manifest": self.manifest,
                "timings": self.timings}
        (directory / "plan.json").write_text(json.dumps(meta, sort_keys=True), encoding="utf-8")
        return directory

    @classmethod
    def load(cls, directory: Path, mmap: bool = True) -> Plan:
        meta = json.loads((directory / "plan.json").read_text(encoding="utf-8"))
        arrays = {name: np.load(directory / f"{name}.npy", mmap_mode="r" if mmap else None,
                                allow_pickle=False) for name in PLAN_ARRAYS}
        return cls(spec=DatasetSpec.from_dict(meta["spec"]), layout=Layout(**meta["layout"]),
                   arrays=arrays, manifest=meta["manifest"], timings=meta.get("timings", {}))


def manifest_fingerprint(manifest: dict[str, Any]) -> str:
    canonical = json.dumps(manifest, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _ranges(n_blocks: int, parts: int) -> list[tuple[int, int]]:
    parts = max(1, min(parts, n_blocks))
    bounds = [n_blocks * i // parts for i in range(parts + 1)]
    return [(bounds[i], bounds[i + 1]) for i in range(parts) if bounds[i] < bounds[i + 1]]


ScanMap = Callable[[Callable[..., ScanResult], Iterable[tuple]], Iterable[ScanResult]]


def build_plan(spec: DatasetSpec, layout: Layout, parallelism: int = 1,
               scan_map: ScanMap | None = None) -> Plan:
    """Runs pass 1 (scan_map maps scan_blocks over block ranges, e.g. a process pool)."""
    import time

    t0 = time.perf_counter()
    n_blocks = -(-spec.orders // layout.orders_per_block)
    ranges = _ranges(n_blocks, parallelism)
    args = [(spec, layout, lo, hi) for lo, hi in ranges]
    if scan_map is None:
        model = OrderModel.build(spec)
        results = [scan_blocks(*a, model=model) for a in args]
    else:
        results = list(scan_map(scan_blocks, args))
    results.sort(key=lambda r: r.block_lo)
    t_scan = time.perf_counter() - t0
    plan = assemble_plan(spec, layout, n_blocks, results)
    plan.timings = {"scan_s": round(t_scan, 3), "assemble_s": round(time.perf_counter() - t0 - t_scan, 3)}
    return plan


def assign_user_ids(seed: int, first_order_by_rank: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Signup times and ids of users: (rank_of_id, id_of_rank, user_created by id - 1).

    A user signs up a random lag before their first order (users without orders at a
    random time in the window); ids are then assigned in signup order, as an
    auto-increment would. first_order_by_rank holds I64_MAX for users without orders.
    """
    U = int(first_order_by_rank.size)
    ranks = np.arange(U, dtype=np.int64)
    signup_bits = lambda slot: hash64(seed, Stream.USER_SIGNUP, ranks * 4 + slot)  # noqa: E731
    lag = 60_000 + (below(signup_bits(0), SIGNUP_LAG_MAX) + below(signup_bits(1), SIGNUP_LAG_MAX)) // 2
    never = SIGNUP_START_MS + below(signup_bits(2), DATASET_END_MS - DAY_MS - SIGNUP_START_MS)
    has_orders = first_order_by_rank != I64_MAX
    created_by_rank = np.where(has_orders, np.maximum(SIGNUP_START_MS, first_order_by_rank - lag), never)
    rank_of_id = np.lexsort((ranks, created_by_rank))
    id_of_rank = np.empty(U, dtype=np.int64)
    id_of_rank[rank_of_id] = np.arange(1, U + 1, dtype=np.int64)
    return rank_of_id, id_of_rank, created_by_rank[rank_of_id]


def first_orders_by_user_rank(spec: DatasetSpec, chunk: int = 1 << 20) -> np.ndarray:
    """created_at of each user rank's first order (I64_MAX if none), without a full plan.

    Reads only the order time and user streams, so it costs a fraction of build_plan;
    the result is identical to the plan scan's, which derives it from the same streams.
    """
    first = np.full(spec.users, I64_MAX, dtype=np.int64)
    for k0 in range(0, spec.orders, chunk):
        k = np.arange(k0, min(spec.orders, k0 + chunk), dtype=np.int64)
        created = order_times(spec.seed, k, spec.orders)
        rank = zipf_rank(hash64(spec.seed, Stream.ORDER_USER, k), spec.users, spec.user_skew_shift)
        np.minimum.at(first, rank, created)
    return first


def user_ids_by_rank(spec: DatasetSpec) -> np.ndarray:
    """id_of_rank for a dataset: the user id of each popularity rank (rank 0 = most orders)."""
    return assign_user_ids(spec.seed, first_orders_by_user_rank(spec))[1]


def assemble_plan(spec: DatasetSpec, layout: Layout, n_blocks: int, results: list[ScanResult]) -> Plan:
    seed = spec.seed
    U, P = spec.users, spec.products

    first = results[0].first_order_by_rank.copy()
    counts = results[0].orders_by_rank.copy()
    sold = results[0].sold.copy()
    returned = results[0].returned.copy()
    last_event = results[0].last_event.copy()
    for r in results[1:]:
        np.minimum(first, r.first_order_by_rank, out=first)
        counts += r.orders_by_rank
        sold += r.sold
        returned += r.returned
        np.maximum(last_event, r.last_event, out=last_event)
    blocks = {name: np.concatenate([r.blocks[name] for r in results]) for name in BLOCK_FIELDS}
    rets = {key: np.concatenate([r.returns[key] for r in results]) for key in results[0].returns}
    assert blocks["first_time"].size == n_blocks

    # ---- users: signup before first order, ids in signup order -------------------------
    ranks = np.arange(U, dtype=np.int64)
    rank_of_id, id_of_rank, user_created = assign_user_ids(seed, first)
    tiers = user_tier(seed, ranks, U)

    # ---- products: restocks, adjustments, opening balance, final stock ------------------
    j = np.arange(P, dtype=np.int64)
    category, price = product_static(seed, j)
    created_p = product_created(seed, j, P)
    window = DATASET_END_MS - DATASET_START_MS

    # Restocks: Poisson-like count with mean 0.5 + sold/250 (randomized rounding), 150-350
    # units each, so restocking roughly keeps pace with demand.
    lam_milli = 500 + sold * 4
    n_restock = np.minimum((lam_milli + below(hash64(seed, Stream.STOCK_RESTOCK, j * 4096), 1000)) // 1000,
                           MAX_RESTOCKS)
    rs_product = np.repeat(j, n_restock)
    rs_seq = np.arange(rs_product.size, dtype=np.int64) - np.repeat(np.cumsum(n_restock) - n_restock, n_restock)
    rs_time = DATASET_START_MS + below(hash64(seed, Stream.STOCK_RESTOCK, rs_product * 4096 + 1 + 2 * rs_seq), window)
    rs_qty = 150 + below(hash64(seed, Stream.STOCK_RESTOCK, rs_product * 4096 + 2 + 2 * rs_seq), 201)

    # Adjustments (cycle counts): 70% of products get one; 70% of those are shrinkage.
    has_adj = below(hash64(seed, Stream.STOCK_ADJUST, j * 16), 1000) < 700
    adj_product = j[has_adj]
    adj_time = DATASET_START_MS + below(hash64(seed, Stream.STOCK_ADJUST, adj_product * 16 + 1), window)
    adj_negative = below(hash64(seed, Stream.STOCK_ADJUST, adj_product * 16 + 2), 10) < 7
    adj_mag = 1 + below(hash64(seed, Stream.STOCK_ADJUST, adj_product * 16 + 3), 5)
    adj_delta = np.where(adj_negative, -adj_mag, adj_mag)

    restock_sum = np.zeros(P, dtype=np.int64)
    np.add.at(restock_sum, rs_product, rs_qty)
    adj_neg_sum = np.zeros(P, dtype=np.int64)
    np.add.at(adj_neg_sum, adj_product[adj_negative], adj_mag[adj_negative])
    adj_net = np.zeros(P, dtype=np.int64)
    np.add.at(adj_net, adj_product, adj_delta)

    # The opening balance covers every outflow, so the running balance never goes
    # negative no matter how events interleave: initial = sold + shrinkage + base.
    base = 5 + below(hash64(seed, Stream.STOCK_BASE, j), 296)
    initial = sold + adj_neg_sum + base
    stock = initial - sold + returned + restock_sum + adj_net
    assert int(stock.min()) >= 0

    last_extra = np.full(P, I64_MIN, dtype=np.int64)
    np.maximum.at(last_extra, rs_product, rs_time)
    np.maximum.at(last_extra, adj_product, adj_time)
    updated_p = np.maximum(created_p, np.maximum(last_event, last_extra))

    # ---- ledger events other than sales and opening balances, in global event order ---
    n_ret, n_rs, n_adj = rets["time"].size, rs_product.size, adj_product.size
    ext_time = np.concatenate([rets["time"], rs_time, adj_time])
    ext_kind = np.concatenate([np.full(n_ret, KIND_RETURN), np.full(n_rs, KIND_RESTOCK),
                               np.full(n_adj, KIND_ADJUST)]).astype(np.int64)
    ext_a = np.concatenate([rets["order_id"], rs_product + 1, adj_product + 1])
    ext_b = np.concatenate([rets["line_no"], rs_seq, np.zeros(n_adj, dtype=np.int64)])
    ext_product_id = np.concatenate([rets["product_index"] + 1, rs_product + 1, adj_product + 1])
    ext_order_id = np.concatenate([rets["order_id"], np.zeros(n_rs + n_adj, dtype=np.int64)])
    ext_delta = np.concatenate([rets["qty"], rs_qty, adj_delta])
    ext_reason = np.concatenate([np.full(n_ret, REASON["return"]), np.full(n_rs, REASON["restock"]),
                                 np.full(n_adj, REASON["adjustment"])]).astype(np.int64)
    order = np.lexsort((ext_b, ext_a, ext_kind, ext_time))
    ext = {name: arr[order] for name, arr in (
        ("ext_time", ext_time), ("ext_kind", ext_kind), ("ext_a", ext_a), ("ext_b", ext_b),
        ("ext_product_id", ext_product_id), ("ext_order_id", ext_order_id),
        ("ext_delta", ext_delta), ("ext_reason", ext_reason))}

    # Bucket b holds the extras with block_first_time[b] <= time < block_first_time[b+1];
    # block b's ledger chunk merges them with its own sales.
    first_time = blocks["first_time"]
    bucket = np.maximum(np.searchsorted(first_time, ext["ext_time"], side="right") - 1, 0)
    ext_start = np.searchsorted(bucket, np.arange(n_blocks + 1), side="left").astype(np.int64)
    per_block = blocks["sale_lines"] + np.diff(ext_start)
    ledger_base = P + np.concatenate([[0], np.cumsum(per_block)[:-1]]).astype(np.int64)

    # ---- manifest: exact expected aggregates per table ------------------------------------
    O = spec.orders
    n_lines = int(blocks["lines"].sum())
    n_sale = int(blocks["sale_lines"].sum())
    ledger_rows = P + n_sale + int(ext_time.size)
    sum_delta = int(initial.sum()) - int(sold.sum()) + int(returned.sum()) + int(restock_sum.sum()) \
        + int(adj_net.sum())
    assert sum_delta == int(stock.sum())
    max_sale_time = int(blocks["max_sale_time"].max())
    tier_counts = np.bincount(tiers, minlength=len(TIERS))

    manifest: dict[str, Any] = {
        "dataset": spec.to_dict(),
        "tables": {
            "users": {
                "rows": U, "sum_id": U * (U + 1) // 2,
                "min_created_ms": int(user_created.min()), "max_created_ms": int(user_created.max()),
                **{f"tier_{t}": int(tier_counts[i]) for i, t in enumerate(TIERS)},
            },
            "products": {
                "rows": P, "sum_id": P * (P + 1) // 2, "sum_price_cents": int(price.sum()),
                "sum_stock": int(stock.sum()), "min_created_ms": int(created_p.min()),
                "max_created_ms": int(created_p.max()), "max_updated_ms": int(updated_p.max()),
            },
            "orders": {
                "rows": O, "sum_id": O * (O + 1) // 2, "sum_user_id": int(np.dot(counts, id_of_rank)),
                "sum_total_cents": int(blocks["sum_total"].sum()),
                "sum_item_count": int(blocks["sum_item_count"].sum()),
                "min_created_ms": int(blocks["min_created"].min()),
                "max_created_ms": int(blocks["max_created"].max()),
                "max_updated_ms": int(blocks["max_updated"].max()),
                **{f"status_{s}": int(blocks[f"status_{s}"].sum()) for s in ORDER_STATUSES},
            },
            "order_items": {
                "rows": n_lines, "sum_quantity": int(blocks["sum_quantity"].sum()),
                "sum_amount_cents": int(blocks["sum_amount"].sum()),
                "sum_product_id": int(blocks["sum_product_id"].sum()),
            },
            "inventory_ledger": {
                "rows": ledger_rows, "sum_id": ledger_rows * (ledger_rows + 1) // 2,
                "sum_delta": sum_delta, "null_order_id": P + n_rs + n_adj,
                "reason_initial": P, "reason_restock": n_rs, "reason_sale": n_sale,
                "reason_return": n_ret, "reason_adjustment": n_adj,
                "min_created_ms": int(created_p.min()),
                "max_created_ms": int(max(max_sale_time, int(ext_time.max()) if ext_time.size else I64_MIN)),
            },
        },
    }

    arrays = {
        "rank_of_id": rank_of_id.astype(np.int64), "id_of_rank": id_of_rank, "user_created": user_created,
        "product_category": category, "product_price": price, "product_created": created_p,
        "product_initial": initial, "product_stock": stock, "product_updated": updated_p,
        **ext,
        "block_first_time": first_time, "block_sale_lines": blocks["sale_lines"],
        "ext_start": ext_start, "ledger_base": ledger_base,
    }
    return Plan(spec=spec, layout=layout, arrays=arrays, manifest=manifest)
