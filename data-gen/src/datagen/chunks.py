"""Load units: a chunk is one transaction's worth of rows for one load phase.

Phases run in dependency order, each table loaded completely before the next:

  users             users
  products          products
  orders            orders + order_items in one transaction (SQL), or order documents
                    with embedded items (MongoDB): the same business unit either way
  inventory_ledger  opening balances, then one chunk per order block (its sales merged
                    with that period's returns, restocks and adjustments)

Within a phase, chunk i always covers the same key range, in ascending key order.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

from .encode import ledger_bson, orders_bson, products_bson, to_csv, users_bson
from .model import OrderModel
from .plan import Plan
from .tables import (
    ledger_block_chunk, ledger_initial_chunk, orders_chunk, products_chunk, table_checks, users_chunk,
)

PHASES: tuple[str, ...] = ("users", "products", "orders", "inventory_ledger")
FORMATS: tuple[str, ...] = ("csv", "bson")


@dataclass
class Part:
    target: str                    # table (SQL) or collection (MongoDB)
    rows: int                      # rows / documents
    payload: bytes | list[bytes]   # CSV bytes, or one BSON document per element
    nbytes: int


@dataclass
class Chunk:
    phase: str
    index: int
    parts: list[Part]
    entities: int                  # rows of the phase's own table (orders, not lines)
    logical_rows: int              # rows in the normalized model (an order + its lines)
    checks: dict[str, dict[str, int]] = field(default_factory=dict)
    build_s: float = 0.0

    @property
    def rows(self) -> int:
        return sum(p.rows for p in self.parts)

    @property
    def nbytes(self) -> int:
        return sum(p.nbytes for p in self.parts)


def chunk_counts(plan: Plan) -> dict[str, int]:
    lay, spec = plan.layout, plan.spec
    n_initial = -(-spec.products // lay.ledger_initial_per_chunk)
    return {
        "users": -(-spec.users // lay.users_per_chunk),
        "products": -(-spec.products // lay.products_per_chunk),
        "orders": plan.n_blocks,
        "inventory_ledger": n_initial + plan.n_blocks,
    }


def _part(target: str, cols, fmt: str, encoder) -> Part:
    if fmt == "csv":
        payload = to_csv(target, cols)
        return Part(target, len(next(iter(cols.values()))), payload, len(payload))
    docs = encoder(cols)
    return Part(target, len(docs), docs, sum(len(d) for d in docs))


def build_chunk(plan: Plan, model: OrderModel, fmt: str, phase: str, index: int) -> Chunk:
    if fmt not in FORMATS:
        raise ValueError(f"unknown format {fmt!r}")
    n = chunk_counts(plan).get(phase)
    if n is None:
        raise ValueError(f"unknown phase {phase!r}")
    if not 0 <= index < n:
        raise IndexError(f"{phase} chunk {index} out of range (phase has {n} chunks)")
    t0 = time.perf_counter()
    lay, spec = plan.layout, plan.spec
    if phase == "users":
        i0 = index * lay.users_per_chunk
        cols = users_chunk(plan, i0, min(spec.users, i0 + lay.users_per_chunk))
        parts = [_part("users", cols, fmt, users_bson)]
        checks = {"users": table_checks("users", cols)}
        entities = logical = parts[0].rows
    elif phase == "products":
        j0 = index * lay.products_per_chunk
        cols = products_chunk(plan, j0, min(spec.products, j0 + lay.products_per_chunk))
        parts = [_part("products", cols, fmt, products_bson)]
        checks = {"products": table_checks("products", cols)}
        entities = logical = parts[0].rows
    elif phase == "orders":
        orders, items, _ = orders_chunk(plan, model, index)
        checks = {"orders": table_checks("orders", orders), "order_items": table_checks("order_items", items)}
        if fmt == "csv":
            parts = [_part("orders", orders, fmt, None), _part("order_items", items, fmt, None)]
        else:
            docs = orders_bson(orders, items)
            parts = [Part("orders", len(docs), docs, sum(len(d) for d in docs))]
        entities = checks["orders"]["rows"]
        logical = entities + checks["order_items"]["rows"]
    elif phase == "inventory_ledger":
        n_initial = -(-spec.products // lay.ledger_initial_per_chunk)
        if index < n_initial:
            j0 = index * lay.ledger_initial_per_chunk
            cols = ledger_initial_chunk(plan, j0, min(spec.products, j0 + lay.ledger_initial_per_chunk))
        else:
            cols = ledger_block_chunk(plan, model, index - n_initial)
        parts = [_part("inventory_ledger", cols, fmt, ledger_bson)]
        checks = {"inventory_ledger": table_checks("inventory_ledger", cols)}
        entities = logical = parts[0].rows
    else:
        raise ValueError(f"unknown phase {phase!r}")
    return Chunk(phase=phase, index=index, parts=parts, entities=entities, logical_rows=logical,
                 checks=checks, build_s=time.perf_counter() - t0)
