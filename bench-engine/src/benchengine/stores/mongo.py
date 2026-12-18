"""MongoDB 7 store (pymongo, C-accelerated BSON).

Documents mirror the loader's layout exactly: orders embed their `items` and a
`shipping` sub-document, so an order with its lines is one document read and a
new order is one atomic insert, where SQL needs a join and a two-table transaction.

Durability matches the SQL engines' commit guarantees: writes and transaction
commits use w:"majority", j:true (the journal is flushed before acknowledging, like
fsync at COMMIT). Multi-document operations (stock_receipt, checkout) run in a
session transaction. MongoDB does not wait on a conflicting lock: a concurrent
write to the same document aborts the transaction with WriteConflict, labelled
TransientTransactionError, and the harness retries the whole transaction, as the
driver's documented retry pattern does; every such conflict is counted.

All client threads of a worker process share one MongoClient whose pool is sized to
exactly that many connections (minPoolSize = maxPoolSize = threads), so the server
sees the same number of client connections as on the SQL engines.
"""

from __future__ import annotations

import contextlib
from typing import Any

from polybench_common.clients import mongo_client
from polybench_common.settings import MongoSettings
from pymongo import errors as merr
from pymongo.mongo_client import MongoClient

from ..access import Line
from .base import (
    CONNECTION, CONSTRAINT, OTHER, TIMEOUT, WRITE_CONFLICT,
    NewOrder, OutOfStock, Store, utc_datetime,
)

_WRITE_CONFLICT = 112
_TIMEOUT_CODES = {50, 262, 202}        # MaxTimeMSExpired, ExceededTimeLimit, NetworkInterfaceExceededTimeLimit
_CONSTRAINT_CODES = {11000, 11001, 121}  # DuplicateKey, DocumentValidationFailure
_COMMIT_ATTEMPTS = 3

HISTORY_PROJECTION = {"status": 1, "item_count": 1, "total_cents": 1, "created_at": 1}


def make_client(settings: MongoSettings, *, pool_size: int, op_timeout_s: float, appname: str) -> MongoClient:
    return mongo_client(settings, appname=appname, maxPoolSize=pool_size, minPoolSize=pool_size,
                        w="majority", journal=True, timeoutMS=int(op_timeout_s * 1000))


def order_document(order: NewOrder) -> dict[str, Any]:
    ts = utc_datetime(order.created_ms)
    a = order.address
    return {
        "_id": order.order_id, "user_id": order.user_id, "status": order.status, "currency": a.currency,
        "payment_method": order.payment_method, "item_count": order.item_count, "total_cents": order.total_cents,
        "shipping": {"city": a.city, "postal_code": a.postal_code, "country": a.country},
        "items": [line_document(line) for line in order.lines],
        "created_at": ts, "updated_at": ts,
    }


def line_document(line: Line) -> dict[str, int]:
    return {"line_no": line.line_no, "product_id": line.product_id, "quantity": line.quantity,
            "unit_price_cents": line.unit_price_cents}


def history_filter(user_id: int, status: str, from_ms: int, to_ms: int) -> dict[str, Any]:
    return {"user_id": user_id, "status": status,
            "created_at": {"$gte": utc_datetime(from_ms), "$lt": utc_datetime(to_ms)}}


def _error_codes(exc: BaseException) -> set[int]:
    codes: set[int] = set()
    code = getattr(exc, "code", None)
    if isinstance(code, int):
        codes.add(code)
    details = getattr(exc, "details", None)
    if isinstance(details, dict):
        for err in details.get("writeErrors") or ():
            if isinstance(err.get("code"), int):
                codes.add(err["code"])
    return codes


class MongoStore(Store):
    engine = "mongo"

    def __init__(self, client: MongoClient, database: str) -> None:
        self.client = client
        db = client[database]
        self.users = db["users"]
        self.products = db["products"]
        self.orders = db["orders"]
        self.ledger = db["inventory_ledger"]

    def close(self) -> None:
        """The client belongs to the worker process, which closes it."""

    def reconnect(self) -> None:
        """The driver's pool replaces broken connections by itself."""

    def classify(self, exc: BaseException) -> str:
        if not isinstance(exc, merr.PyMongoError):
            return CONNECTION if isinstance(exc, OSError) else OTHER
        codes = _error_codes(exc)
        if _WRITE_CONFLICT in codes or exc.has_error_label("TransientTransactionError"):
            return WRITE_CONFLICT
        if getattr(exc, "timeout", False) or codes & _TIMEOUT_CODES:
            return TIMEOUT
        if codes & _CONSTRAINT_CODES:
            return CONSTRAINT
        if isinstance(exc, merr.ConnectionFailure):  # AutoReconnect, NetworkTimeout, ServerSelectionTimeoutError
            return CONNECTION
        return OTHER

    def _transaction(self, body) -> None:
        with self.client.start_session() as session:
            session.start_transaction()
            try:
                body(session)
            except BaseException:
                if session.in_transaction:
                    with contextlib.suppress(merr.PyMongoError):
                        session.abort_transaction()
                raise
            for attempt in range(1, _COMMIT_ATTEMPTS + 1):
                try:
                    session.commit_transaction()
                    return
                except merr.PyMongoError as exc:
                    # The commit may have been applied: retrying commitTransaction is idempotent.
                    if exc.has_error_label("UnknownTransactionCommitResult") and attempt < _COMMIT_ATTEMPTS:
                        continue
                    raise

    # ---- reads ------------------------------------------------------------------------------
    def product_view(self, product_id: int) -> int:
        return 1 if self.products.find_one({"_id": product_id}) else 0

    def user_view(self, user_id: int) -> int:
        return 1 if self.users.find_one({"_id": user_id}) else 0

    def order_view(self, order_id: int, created_ms: int) -> int:
        doc = self.orders.find_one({"_id": order_id})
        return len(doc["items"]) if doc else 0

    def order_history(self, user_id: int, status: str, from_ms: int, to_ms: int, limit: int) -> int:
        cursor = (self.orders.find(history_filter(user_id, status, from_ms, to_ms), HISTORY_PROJECTION)
                  .sort("created_at", -1).limit(limit))
        return len(list(cursor))

    # ---- writes -----------------------------------------------------------------------------
    def product_price_update(self, product_id: int, price_cents: int, now_ms: int) -> int:
        return self.products.update_one(
            {"_id": product_id}, {"$set": {"price_cents": price_cents, "updated_at": utc_datetime(now_ms)}}
        ).matched_count

    def place_order(self, order: NewOrder) -> None:
        self.orders.insert_one(order_document(order))

    def order_status_update(self, order_id: int, created_ms: int, status: str, now_ms: int) -> int:
        return self.orders.update_one(
            {"_id": order_id}, {"$set": {"status": status, "updated_at": utc_datetime(now_ms)}}
        ).matched_count

    def cart_open(self, order: NewOrder) -> None:
        self.place_order(order)

    def cart_add(self, order_id: int, created_ms: int, line: Line, now_ms: int) -> int:
        return self.orders.update_one(
            {"_id": order_id, "status": "cart"},
            {"$push": {"items": line_document(line)},
             "$inc": {"item_count": 1, "total_cents": line.amount},
             "$set": {"updated_at": utc_datetime(now_ms)}},
        ).matched_count

    def cart_submit(self, order_id: int, created_ms: int, payment_method: str, now_ms: int) -> int:
        return self.orders.update_one(
            {"_id": order_id, "status": "cart"},
            {"$set": {"status": "pending", "payment_method": payment_method, "updated_at": utc_datetime(now_ms)}},
        ).matched_count

    def stock_receipt(self, ledger_id: int, product_id: int, quantity: int, now_ms: int) -> None:
        ts = utc_datetime(now_ms)

        def body(session) -> None:
            if self.products.update_one({"_id": product_id}, {"$inc": {"stock": quantity}, "$set": {"updated_at": ts}},
                                        session=session).matched_count != 1:
                raise LookupError(f"product {product_id} does not exist")
            self.ledger.insert_one({"_id": ledger_id, "product_id": product_id, "order_id": None,
                                    "delta": quantity, "reason": "restock", "created_at": ts}, session=session)

        self._transaction(body)

    def checkout(self, order: NewOrder, ledger_ids: tuple[int, ...]) -> None:
        ts = utc_datetime(order.created_ms)

        def body(session) -> None:
            for line in sorted(order.lines, key=lambda x: x.product_id):
                res = self.products.update_one(
                    {"_id": line.product_id, "stock": {"$gte": line.quantity}},
                    {"$inc": {"stock": -line.quantity}, "$set": {"updated_at": ts}}, session=session)
                if res.matched_count != 1:
                    raise OutOfStock(line.product_id)
            self.orders.insert_one(order_document(order), session=session)
            self.ledger.insert_many(
                [{"_id": lid, "product_id": line.product_id, "order_id": order.order_id, "delta": -line.quantity,
                  "reason": "sale", "created_at": ts} for lid, line in zip(ledger_ids, order.lines, strict=True)],
                ordered=True, session=session)

        self._transaction(body)
