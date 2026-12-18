"""Workload definitions W1-W5: operation mixes, engine-independent.

Each workload is a weighted mix of named operations. Every client picks its next
operation from the mix with its own seeded RNG; the realised counts per operation
are reported with every run, so the actual ratio is always visible.

Some operations act on state the client built up earlier (its open cart, the
orders it placed and moves through fulfilment). When that state is empty, the
operation is replaced by a fallback of the same kind (a write by a write, a read by
a read), so the read/write ratio holds exactly even then; fallbacks are counted.
"""

from __future__ import annotations

from dataclasses import dataclass, field

READ, WRITE, TXN = "read", "write", "transaction"


@dataclass(frozen=True)
class Operation:
    name: str
    kind: str          # read | write | transaction (multi-statement, all-or-nothing)
    description: str


OPERATIONS: dict[str, Operation] = {op.name: op for op in (
    Operation("product_view", READ,
              "Product page: one product by primary key, with its attributes document"),
    Operation("user_view", READ,
              "Account page: one user by primary key"),
    Operation("order_view", READ,
              "Order detail: one order and its line items by (order_id, created_at). "
              "SQL joins orders and order_items; MongoDB reads one document with embedded items"),
    Operation("order_history", READ,
              "Order history: a user's orders with one status inside a 3-month window, "
              "newest first, LIMIT 20"),
    Operation("cart_view", READ,
              "The client's open cart with its lines (same access path as order_view)"),
    Operation("product_price_update", WRITE,
              "Catalog edit: set one product's price"),
    Operation("place_order", WRITE,
              "New order with 1-8 lines, status 'pending'. SQL inserts orders + order_items in one "
              "transaction; MongoDB inserts one document"),
    Operation("order_status_update", WRITE,
              "Fulfilment step on an order the client placed: pending -> paid -> shipped -> delivered"),
    Operation("cart_update", WRITE,
              "Cart change: open a cart (new 'cart' order with one line), add a line (SQL: insert "
              "order_items + update the order's totals in one transaction; MongoDB: one $push/$inc "
              "update), or submit it (status 'cart' -> 'pending')"),
    Operation("stock_receipt", TXN,
              "Warehouse receipt event: append a 'restock' row to inventory_ledger and raise "
              "products.stock by the same amount, atomically"),
    Operation("checkout", TXN,
              "ACID checkout: decrement stock of every line's product (refusing to go below zero), "
              "insert the order and its lines, append one 'sale' ledger row per line; "
              "all or nothing. Out of stock rolls back and counts as a business abort"),
)}


@dataclass(frozen=True)
class Workload:
    name: str
    title: str
    summary: str
    mix: tuple[tuple[str, int], ...]                 # (operation, weight in percent)
    fallbacks: dict[str, str] = field(default_factory=dict)
    sells_stock: bool = False                        # needs stock topped up before the run

    def __post_init__(self) -> None:
        if sum(w for _, w in self.mix) != 100:
            raise ValueError(f"{self.name}: mix weights must add up to 100")
        for op, _ in self.mix:
            if op not in OPERATIONS:
                raise ValueError(f"{self.name}: unknown operation {op}")
        for op, fb in self.fallbacks.items():
            if (OPERATIONS[op].kind == READ) != (OPERATIONS[fb].kind == READ):
                raise ValueError(f"{self.name}: fallback {op} -> {fb} changes the read/write ratio")

    @property
    def operations(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys([op for op, _ in self.mix] + list(self.fallbacks.values())))

    @property
    def read_percent(self) -> int:
        return sum(w for op, w in self.mix if OPERATIONS[op].kind == READ)

    @property
    def write_percent(self) -> int:
        return 100 - self.read_percent

    @property
    def transactional_percent(self) -> int:
        return sum(w for op, w in self.mix if OPERATIONS[op].kind == TXN)

    @property
    def ratio_label(self) -> str:
        if self.transactional_percent == 100:
            return "100% transactional"
        return f"{self.read_percent}% read / {self.write_percent}% write"

    def describe(self) -> dict:
        return {
            "name": self.name, "title": self.title, "summary": self.summary,
            "read_percent": self.read_percent, "write_percent": self.write_percent,
            "transactional_percent": self.transactional_percent, "ratio": self.ratio_label,
            "mix": [{"operation": op, "weight": w, "kind": OPERATIONS[op].kind,
                     "description": OPERATIONS[op].description} for op, w in self.mix],
            "fallbacks": dict(self.fallbacks),
        }


WORKLOADS: dict[str, Workload] = {w.name: w for w in (
    Workload(
        "W1", "Read-heavy catalog & single-document fetch",
        "95% point reads by primary key (products, orders with their items, users), 5% price edits. "
        "Order reads are where MongoDB's embedded line items save the join",
        (("product_view", 60), ("order_view", 25), ("user_view", 10), ("product_price_update", 5)),
    ),
    Workload(
        "W2", "Order-history analytical range query",
        "80% order-history range queries (user_id + status + created_at window, newest first), "
        "20% order placement and status changes. Run on both profiles: the optimized one adds the "
        "(user_id, status, created_at DESC) index and monthly range partitions",
        (("order_history", 80), ("place_order", 10), ("order_status_update", 10)),
        fallbacks={"order_status_update": "place_order"},
    ),
    Workload(
        "W3", "Balanced e-commerce traffic",
        "50% product and cart views, 50% cart updates and order status changes",
        (("product_view", 40), ("cart_view", 10), ("cart_update", 30), ("order_status_update", 20)),
        fallbacks={"cart_view": "product_view", "order_status_update": "cart_update"},
    ),
    Workload(
        "W4", "Write-heavy order ingestion",
        "60% new orders, 20% warehouse receipt events (ledger append + stock increment), "
        "20% order and product reads",
        (("place_order", 60), ("stock_receipt", 20), ("order_view", 10), ("product_view", 10)),
    ),
    Workload(
        "W5", "Multi-document ACID checkout",
        "100% checkout transactions spanning products, orders, order_items and inventory_ledger",
        (("checkout", 100),),
        sells_stock=True,
    ),
)}


class MixPicker:
    """Maps a uniform integer in [0, 100) to an operation of the mix."""

    def __init__(self, workload: Workload) -> None:
        self.table: list[str] = []
        for op, weight in workload.mix:
            self.table.extend([op] * weight)

    def __call__(self, r: int) -> str:
        return self.table[r]


def parse_workloads(raw: str | None) -> list[str]:
    if not raw or raw.strip().lower() == "all":
        return list(WORKLOADS)
    names = [w.strip().upper() for w in raw.replace(",", " ").split() if w.strip()]
    unknown = [w for w in names if w not in WORKLOADS]
    if unknown:
        raise ValueError(f"unknown workload(s) {', '.join(unknown)}; choose from {', '.join(WORKLOADS)}")
    return list(dict.fromkeys(names))
