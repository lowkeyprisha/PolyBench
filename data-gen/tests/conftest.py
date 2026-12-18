from __future__ import annotations

import io
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pacsv
import pytest
from polybench_common.domain import COLUMNS

from datagen.chunks import PHASES, build_chunk, chunk_counts
from datagen.model import OrderModel
from datagen.plan import Layout, Plan, build_plan
from datagen.spec import DatasetSpec

REPO = Path(__file__).resolve().parents[2]
SCALE, SEED = "0.002", 7  # 20k orders, 2k users, 1k products: every code path, seconds to run
TS = pa.timestamp("ms")

ARROW_TYPES = {
    "users": {"user_id": pa.int64(), "email": pa.string(), "full_name": pa.string(), "country_code": pa.string(),
              "city": pa.string(), "tier": pa.string(), "created_at": TS},
    "products": {"product_id": pa.int64(), "sku": pa.string(), "name": pa.string(), "category": pa.string(),
                 "brand": pa.string(), "price_cents": pa.int64(), "stock": pa.int64(), "attributes": pa.string(),
                 "description": pa.string(), "created_at": TS, "updated_at": TS},
    "orders": {"order_id": pa.int64(), "user_id": pa.int64(), "status": pa.string(), "currency": pa.string(),
               "payment_method": pa.string(), "item_count": pa.int64(), "total_cents": pa.int64(),
               "ship_city": pa.string(), "ship_postal_code": pa.string(), "ship_country": pa.string(),
               "created_at": TS, "updated_at": TS},
    "order_items": {"order_id": pa.int64(), "line_no": pa.int64(), "product_id": pa.int64(),
                    "quantity": pa.int64(), "unit_price_cents": pa.int64()},
    "inventory_ledger": {"ledger_id": pa.int64(), "product_id": pa.int64(), "order_id": pa.int64(),
                         "delta": pa.int64(), "reason": pa.string(), "created_at": TS},
}


def parse_csv(table: str, payload: bytes) -> pa.Table:
    """Reads loader CSV the way PostgreSQL does: unquoted empty = NULL, quoted empty = ''."""
    names = list(COLUMNS[table])
    return pacsv.read_csv(
        io.BytesIO(payload),
        read_options=pacsv.ReadOptions(column_names=names),
        parse_options=pacsv.ParseOptions(newlines_in_values=False),
        convert_options=pacsv.ConvertOptions(column_types=ARROW_TYPES[table], strings_can_be_null=False,
                                             quoted_strings_can_be_null=False),
    )


@dataclass
class Dataset:
    spec: DatasetSpec
    plan: Plan
    csv: dict[str, bytes]        # table -> concatenated CSV payload
    bson: dict[str, list[bytes]]  # collection -> documents
    tables: dict[str, pa.Table]   # parsed CSV


def generate(spec: DatasetSpec, batch_rows: int = 50_000) -> Dataset:
    plan = build_plan(spec, Layout.from_batch_rows(batch_rows))
    model = OrderModel.build(spec)
    counts = chunk_counts(plan)
    csv: dict[str, bytearray] = {}
    bson: dict[str, list[bytes]] = {}
    for phase in PHASES:
        for i in range(counts[phase]):
            for part in build_chunk(plan, model, "csv", phase, i).parts:
                csv.setdefault(part.target, bytearray()).extend(part.payload)
            for part in build_chunk(plan, model, "bson", phase, i).parts:
                bson.setdefault(part.target, []).extend(part.payload)
    payloads = {t: bytes(b) for t, b in csv.items()}
    return Dataset(spec, plan, payloads, bson, {t: parse_csv(t, b) for t, b in payloads.items()})


@pytest.fixture(scope="session")
def dataset() -> Dataset:
    return generate(DatasetSpec.build(SCALE, SEED))


@pytest.fixture(scope="session")
def repo() -> Path:
    return REPO
