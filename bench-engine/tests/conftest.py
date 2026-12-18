"""Shared fixtures: a small dataset's access model and an in-memory store with the
same semantics as the engine stores (constraints included), so the workload logic
can be checked for correctness without a database."""

from __future__ import annotations

import pytest
from benchengine.access import AccessModel, Line
from benchengine.stores.base import NewOrder, OutOfStock, Store
from datagen.spec import DatasetSpec


@pytest.fixture(scope="session")
def spec() -> DatasetSpec:
    return DatasetSpec.build("0.002", 5)


@pytest.fixture(scope="session")
def model(spec) -> AccessModel:
    return AccessModel.build(spec)


class FakeError(Exception):
    def __init__(self, kind: str) -> None:
        super().__init__(kind)
        self.kind = kind


class MemoryStore(Store):
    """Enforces what the databases enforce: unique keys, stock >= 0, item limits."""

    engine = "memory"

    def __init__(self, model: AccessModel, initial_stock: int = 50) -> None:
        spec = model.spec
        self.n_orders = spec.orders
        self.stock = {pid: initial_stock for pid in range(1, spec.products + 1)}
        self.ledger: dict[int, tuple[int, int | None, int, str]] = {
            -pid: (pid, None, initial_stock, "initial") for pid in self.stock}
        self.orders: dict[int, dict] = {}
        self.users = set(int(u) for u in model.user_ids)
        self.failures: list[str] = []     # error kinds to raise on the next calls
        self.calls = 0

    def _maybe_fail(self) -> None:
        self.calls += 1
        if self.failures:
            raise FakeError(self.failures.pop(0))

    def classify(self, exc: BaseException) -> str:
        return exc.kind if isinstance(exc, FakeError) else "other"

    def reconnect(self) -> None:
        pass

    def product_view(self, product_id: int) -> int:
        self._maybe_fail()
        return 1 if product_id in self.stock else 0

    def user_view(self, user_id: int) -> int:
        self._maybe_fail()
        return 1 if user_id in self.users else 0

    def order_view(self, order_id: int, created_ms: int) -> int:
        self._maybe_fail()
        if order_id in self.orders:
            o = self.orders[order_id]
            assert o["created_ms"] == created_ms
            return len(o["items"])
        return 1 if 1 <= order_id <= self.n_orders else 0

    def order_history(self, user_id, status, from_ms, to_ms, limit) -> int:
        self._maybe_fail()
        assert from_ms < to_ms and limit == 20
        return 3

    def product_price_update(self, product_id, price_cents, now_ms) -> int:
        self._maybe_fail()
        assert price_cents > 0
        return 1 if product_id in self.stock else 0

    def _insert(self, order: NewOrder) -> None:
        assert order.order_id not in self.orders and order.order_id > self.n_orders
        assert 1 <= order.item_count <= 8
        assert len({line.product_id for line in order.lines}) == order.item_count
        assert [line.line_no for line in order.lines] == list(range(1, order.item_count + 1))
        self.orders[order.order_id] = {"status": order.status, "created_ms": order.created_ms,
                                       "items": list(order.lines), "item_count": order.item_count,
                                       "total": order.total_cents, "payment": order.payment_method}

    def place_order(self, order: NewOrder) -> None:
        self._maybe_fail()
        self._insert(order)

    def order_status_update(self, order_id, created_ms, status, now_ms) -> int:
        self._maybe_fail()
        o = self.orders.get(order_id)
        if o is None:
            return 0
        assert (o["status"], status) in {("pending", "paid"), ("paid", "shipped"), ("shipped", "delivered")}
        o["status"] = status
        return 1

    def cart_open(self, order: NewOrder) -> None:
        self._maybe_fail()
        assert order.status == "cart" and order.payment_method == "none"
        self._insert(order)

    def cart_add(self, order_id, created_ms, line: Line, now_ms) -> int:
        self._maybe_fail()
        o = self.orders.get(order_id)
        if o is None or o["status"] != "cart":
            return 0
        assert line.line_no == len(o["items"]) + 1
        assert line.product_id not in {x.product_id for x in o["items"]}
        o["items"].append(line)
        o["item_count"] += 1
        o["total"] += line.amount
        return 1

    def cart_submit(self, order_id, created_ms, payment_method, now_ms) -> int:
        self._maybe_fail()
        o = self.orders.get(order_id)
        if o is None or o["status"] != "cart":
            return 0
        assert payment_method != "none"
        o["status"], o["payment"] = "pending", payment_method
        return 1

    def stock_receipt(self, ledger_id, product_id, quantity, now_ms) -> None:
        self._maybe_fail()
        assert ledger_id not in self.ledger and quantity > 0
        self.stock[product_id] += quantity
        self.ledger[ledger_id] = (product_id, None, quantity, "restock")

    def checkout(self, order: NewOrder, ledger_ids) -> None:
        self._maybe_fail()
        for line in order.lines:
            if self.stock[line.product_id] < line.quantity:
                raise OutOfStock(line.product_id)
        assert len(set(ledger_ids)) == len(ledger_ids) == order.item_count
        assert not set(ledger_ids) & set(self.ledger)
        for lid, line in zip(ledger_ids, order.lines, strict=True):
            self.stock[line.product_id] -= line.quantity
            self.ledger[lid] = (line.product_id, order.order_id, -line.quantity, "sale")
        self._insert(order)

    def invariant_violations(self) -> list[str]:
        problems = []
        sums: dict[int, int] = {}
        for pid, _, delta, _ in self.ledger.values():
            sums[pid] = sums.get(pid, 0) + delta
        for pid, stock in self.stock.items():
            if stock < 0 or stock != sums.get(pid, 0):
                problems.append(f"product {pid}: stock {stock} != ledger {sums.get(pid, 0)}")
        for oid, o in self.orders.items():
            if o["item_count"] != len(o["items"]) or o["total"] != sum(x.amount for x in o["items"]):
                problems.append(f"order {oid}: totals do not match its lines")
        return problems


@pytest.fixture
def memory_store(model) -> MemoryStore:
    return MemoryStore(model)
