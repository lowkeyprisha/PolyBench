"""What every engine store implements, and how failures are classified.

A store owns one connection (one MongoClient connection pool slot for MongoDB) and
runs the workload operations with the engine's native access path. The SQL text,
filters and documents are module constants, so the plan capture reuses exactly
what the clients run.

Error kinds:
  deadlock          PostgreSQL 40P01, MySQL 1213
  serialization     PostgreSQL 40001
  lock_timeout      PostgreSQL 55P03, MySQL 1205
  write_conflict    MongoDB WriteConflict (112) and TransientTransactionError
  timeout           statement / operation time limit
  connection        the connection broke; the store reconnects
  constraint        unique / check / validator violation
  other             anything else
The first four are transient: the operation is retried as a whole (a transaction
from BEGIN), and every occurrence is counted, retried or not.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from ..access import Address, Line

DEADLOCK = "deadlock"
SERIALIZATION = "serialization"
LOCK_TIMEOUT = "lock_timeout"
WRITE_CONFLICT = "write_conflict"
TIMEOUT = "timeout"
CONNECTION = "connection"
CONSTRAINT = "constraint"
OTHER = "other"

RETRYABLE = frozenset({DEADLOCK, SERIALIZATION, LOCK_TIMEOUT, WRITE_CONFLICT})
ERROR_KINDS = (DEADLOCK, SERIALIZATION, LOCK_TIMEOUT, WRITE_CONFLICT, TIMEOUT, CONNECTION, CONSTRAINT, OTHER)

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def utc_datetime(ms: int) -> datetime:
    """Timezone-aware UTC datetime (PostgreSQL TIMESTAMPTZ, BSON date)."""
    return _EPOCH + timedelta(milliseconds=ms)


def naive_utc_datetime(ms: int) -> datetime:
    """Naive UTC datetime (MySQL DATETIME(3) holds UTC wall-clock values by convention)."""
    return (_EPOCH + timedelta(milliseconds=ms)).replace(tzinfo=None)


@dataclass(frozen=True)
class NewOrder:
    order_id: int
    user_id: int
    status: str
    payment_method: str
    address: Address
    created_ms: int
    lines: tuple[Line, ...]

    @property
    def item_count(self) -> int:
        return len(self.lines)

    @property
    def total_cents(self) -> int:
        return sum(line.amount for line in self.lines)


class OutOfStock(Exception):
    """Business rule: a checkout line asked for more units than the product has."""


class Store:
    """Interface. Return values: rows read, rows matched, or nothing for inserts."""

    engine = "?"

    def close(self) -> None: ...
    def reconnect(self) -> None: ...
    def classify(self, exc: BaseException) -> str: ...

    # reads
    def product_view(self, product_id: int) -> int: ...
    def user_view(self, user_id: int) -> int: ...
    def order_view(self, order_id: int, created_ms: int) -> int: ...
    def order_history(self, user_id: int, status: str, from_ms: int, to_ms: int, limit: int) -> int: ...

    # writes
    def product_price_update(self, product_id: int, price_cents: int, now_ms: int) -> int: ...
    def place_order(self, order: NewOrder) -> None: ...
    def order_status_update(self, order_id: int, created_ms: int, status: str, now_ms: int) -> int: ...
    def cart_open(self, order: NewOrder) -> None: ...
    def cart_add(self, order_id: int, created_ms: int, line: Line, now_ms: int) -> int: ...
    def cart_submit(self, order_id: int, created_ms: int, payment_method: str, now_ms: int) -> int: ...
    def stock_receipt(self, ledger_id: int, product_id: int, quantity: int, now_ms: int) -> None: ...
    def checkout(self, order: NewOrder, ledger_ids: tuple[int, ...]) -> None: ...
