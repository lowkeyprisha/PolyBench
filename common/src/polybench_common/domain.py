"""The logical data model every component agrees on.

These constants mirror the DDL in infra/schemas (PostgreSQL and MySQL tables, the
MongoDB $jsonSchema validators). The data-gen test suite parses the DDL files and
fails if a column list or enum here drifts from them.
"""

from __future__ import annotations

from datetime import UTC, datetime

ENGINES: tuple[str, ...] = ("postgres", "mysql", "mongo")
SQL_ENGINES: tuple[str, ...] = ("postgres", "mysql")
PROFILES: tuple[str, ...] = ("baseline", "optimized")

# polybench_meta.schema_version written by infra/schemas; clients refuse other versions.
SCHEMA_VERSION = "1"

# ---- enums (CHECK constraints / validator enums) ------------------------------
TIERS: tuple[str, ...] = ("standard", "plus", "premium")
ORDER_STATUSES: tuple[str, ...] = ("cart", "pending", "paid", "shipped", "delivered", "cancelled", "returned")
PAYMENT_METHODS: tuple[str, ...] = ("none", "card", "paypal", "apple_pay", "gift_card", "bank_transfer")
LEDGER_REASONS: tuple[str, ...] = ("initial", "restock", "sale", "return", "adjustment")

# Orders in these states have been paid for, so each of their lines produced a
# 'sale' movement in the inventory ledger. 'returned' orders also have 'return' rows.
SALE_STATUSES: tuple[str, ...] = ("paid", "shipped", "delivered", "returned")

# ---- the dataset time window ------------------------------------------------------
# 24 calendar months. The optimized profile partitions orders by month over exactly
# this window, plus a history partition before it and a future partition after it.
DATASET_START = datetime(2024, 1, 1, tzinfo=UTC)
DATASET_END = datetime(2026, 1, 1, tzinfo=UTC)
DATASET_START_MS = 1_704_067_200_000
DATASET_END_MS = 1_767_225_600_000
assert DATASET_START_MS == int(DATASET_START.timestamp()) * 1000
assert DATASET_END_MS == int(DATASET_END.timestamp()) * 1000


def month_starts_ms() -> list[int]:
    """Epoch-ms of every month start from DATASET_START to DATASET_END inclusive (25 values)."""
    out = []
    year, month = DATASET_START.year, DATASET_START.month
    while True:
        ts = datetime(year, month, 1, tzinfo=UTC)
        out.append(int(ts.timestamp()) * 1000)
        if ts >= DATASET_END:
            return out
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)


# ---- tables -------------------------------------------------------------------------
# Column order is the DDL order: bulk loaders send rows in exactly this order.
COLUMNS: dict[str, tuple[str, ...]] = {
    "users": ("user_id", "email", "full_name", "country_code", "city", "tier", "created_at"),
    "products": (
        "product_id", "sku", "name", "category", "brand", "price_cents", "stock",
        "attributes", "description", "created_at", "updated_at",
    ),
    "orders": (
        "order_id", "user_id", "status", "currency", "payment_method", "item_count", "total_cents",
        "ship_city", "ship_postal_code", "ship_country", "created_at", "updated_at",
    ),
    "order_items": ("order_id", "line_no", "product_id", "quantity", "unit_price_cents"),
    "inventory_ledger": ("ledger_id", "product_id", "order_id", "delta", "reason", "created_at"),
}

PRIMARY_KEYS: dict[str, tuple[str, ...]] = {
    "users": ("user_id",),
    "products": ("product_id",),
    "orders": ("order_id",),  # (order_id, created_at) on the partitioned optimized table
    "order_items": ("order_id", "line_no"),
    "inventory_ledger": ("ledger_id",),
}

# VARCHAR/CHAR limits, enforced by the generator's tests.
MAX_LENGTHS: dict[tuple[str, str], int] = {
    ("users", "email"): 254,
    ("users", "full_name"): 120,
    ("users", "city"): 80,
    ("products", "sku"): 24,
    ("products", "name"): 160,
    ("products", "category"): 48,
    ("products", "brand"): 48,
    ("orders", "ship_city"): 80,
    ("orders", "ship_postal_code"): 12,
}
FIXED_LENGTHS: dict[tuple[str, str], int] = {
    ("users", "country_code"): 2,
    ("orders", "currency"): 3,
    ("orders", "ship_country"): 2,
}

# MongoDB collections (orders embed their line items, so there is no order_items).
COLLECTIONS: tuple[str, ...] = ("users", "products", "orders", "inventory_ledger")

# Secondary indexes of the optimized profile; identical names on every engine.
OPTIMIZED_INDEXES: tuple[str, ...] = ("idx_orders_user_status_created", "idx_ledger_product_created")
