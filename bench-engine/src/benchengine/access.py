"""The key space the workloads touch, derived from the dataset definition.

The generator is deterministic, so the benchmark knows every key without scanning
the database (a scan would warm the caches a cold run must find empty):

  products   popularity rank -> product id through the generator's own permutation,
             with the catalog price list
  users      activity rank -> user id (ids follow signup order, which depends on each
             user's first order: datagen.plan.user_ids_by_rank, cached on disk)
  orders     index k -> (order_id = k + 1, created_at) from the generator's time
             model, so lookups can carry the partition key, as a partition-aware
             application would

Skew reuses the dataset's law: Zipf-Mandelbrot with exponent 1 and shift n/1000, so
the top 1% of users/products/recent orders receive about 35% of the requests, the
same concentration that shaped the data. It is sampled through its continuous
inverse, q * ((1 + n/q)**u - 1), which needs no per-key table.

Every client thread owns a Sampler seeded from (run seed, thread index): the
request stream of each client is reproducible, whatever the interleaving.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

import numpy as np
from datagen.hashing import pick
from datagen.model import (
    COUNTRY_CODES, COUNTRY_CURRENCY, CITY_NAMES, ITEM_COUNT_CUM, PAYMENT_CUM, QTY_CUM,
    ProductPermutation, product_static, user_home,
)
from datagen.spec import SKEW_SHIFT_DIVISOR, DatasetSpec
from datagen.timeline import order_times
from polybench_common.domain import DATASET_END_MS, PAYMENT_METHODS, month_starts_ms
from polybench_common.results import adopt_owner

log = logging.getLogger("benchengine.access")

ACCESS_VERSION = "1"   # bump when any sampling rule below changes
ADDRESS_POOL = 4096    # distinct shipping addresses new orders draw from
MAX_LINES = 8

# W2: the status a customer filters their order history by.
HISTORY_STATUS_WEIGHTS: tuple[tuple[str, int], ...] = (
    ("delivered", 55), ("shipped", 15), ("cancelled", 10), ("returned", 10), ("paid", 5), ("pending", 5),
)
HISTORY_WINDOW_MONTHS = 3     # [month m, month m + 3): prunes to exactly 3 monthly partitions
HISTORY_LAST_ENDS = 12        # the window ends on one of the last 12 month boundaries
HISTORY_LIMIT = 20

RESTOCK_MIN, RESTOCK_MAX = 50, 250       # units per warehouse receipt (W4)
PRICE_CHANGE_PCT = (90, 110)             # W1 price update: base price x 90%..110%

_HISTORY_STATUSES = tuple(s for s, _ in HISTORY_STATUS_WEIGHTS)
_HISTORY_CUM = np.cumsum([w for _, w in HISTORY_STATUS_WEIGHTS]).astype(np.int64)
_MONTHS = month_starts_ms()
_HISTORY_WINDOWS = tuple((_MONTHS[i - HISTORY_WINDOW_MONTHS], _MONTHS[i])
                         for i in range(len(_MONTHS) - HISTORY_LAST_ENDS, len(_MONTHS)))


@dataclass(frozen=True)
class Address:
    country: str
    currency: str
    city: str
    postal_code: str


class AccessModel:
    """Read-only facts about the dataset that clients sample from."""

    def __init__(self, spec: DatasetSpec, user_ids: np.ndarray, prices: np.ndarray,
                 addresses: tuple[Address, ...]) -> None:
        if user_ids.size != spec.users or prices.size != spec.products:
            raise ValueError("access model arrays do not match the dataset spec")
        self.spec = spec
        self.user_ids = user_ids
        self.prices = prices
        self.permutation = ProductPermutation.build(spec.seed, spec.products)
        self.addresses = addresses
        self.order_shift = max(1, spec.orders // SKEW_SHIFT_DIVISOR)

    # ---- construction --------------------------------------------------------------------
    @staticmethod
    def cache_dir(root: Path, spec: DatasetSpec) -> Path:
        return root / f"access-v{ACCESS_VERSION}-d{spec.version}-scale{spec.scale}-seed{spec.seed}"

    @classmethod
    def prepare(cls, spec: DatasetSpec, cache_root: Path) -> Path:
        """Computes the user-id table once per dataset and caches it; returns the folder."""
        folder = cls.cache_dir(cache_root, spec)
        if (folder / "spec.json").is_file() and (folder / "user_ids.npy").is_file():
            stored = json.loads((folder / "spec.json").read_text(encoding="utf-8"))
            if stored == spec.to_dict():
                return folder
        from datagen.plan import user_ids_by_rank

        t0 = time.perf_counter()
        user_ids = user_ids_by_rank(spec)
        folder.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(prefix=".user_ids.", suffix=".npy", dir=folder)
        os.close(fd)
        np.save(tmp, user_ids, allow_pickle=False)
        os.replace(tmp, folder / "user_ids.npy")
        (folder / "spec.json").write_text(json.dumps(spec.to_dict(), sort_keys=True), encoding="utf-8")
        adopt_owner([cache_root, folder, folder / "user_ids.npy", folder / "spec.json"], cache_root.parent)
        log.info("derived %s user ids for %s in %.1fs", f"{spec.users:,}", spec.label, time.perf_counter() - t0)
        return folder

    @classmethod
    def load(cls, spec: DatasetSpec, folder: Path) -> AccessModel:
        user_ids = np.load(folder / "user_ids.npy", mmap_mode="r", allow_pickle=False)
        return cls.build(spec, user_ids=user_ids)

    @classmethod
    def build(cls, spec: DatasetSpec, user_ids: np.ndarray | None = None) -> AccessModel:
        if user_ids is None:
            from datagen.plan import user_ids_by_rank

            user_ids = user_ids_by_rank(spec)
        j = np.arange(spec.products, dtype=np.int64)
        _, prices = product_static(spec.seed, j)
        return cls(spec, user_ids, prices, _address_pool(spec.seed))


def _address_pool(seed: int) -> tuple[Address, ...]:
    from datagen.tables import postal_codes

    ranks = np.arange(ADDRESS_POOL, dtype=np.int64)
    country, city = user_home(seed, ranks)
    postal = postal_codes(seed, ranks, country).to_pylist()
    return tuple(Address(COUNTRY_CODES[c], COUNTRY_CURRENCY[c], CITY_NAMES[ci], p)
                 for c, ci, p in zip(country.tolist(), city.tolist(), postal, strict=True))


@dataclass(frozen=True)
class Line:
    line_no: int
    product_id: int
    quantity: int
    unit_price_cents: int

    @property
    def amount(self) -> int:
        return self.quantity * self.unit_price_cents


class Sampler:
    """Buffered, vectorised draws for one client thread."""

    BUFFER = 512

    def __init__(self, model: AccessModel, seed: int, stream: int) -> None:
        self.m = model
        self.gen = np.random.Generator(np.random.PCG64([seed & 0xFFFF_FFFF_FFFF_FFFF, stream]))
        self._buf: dict[str, list] = {}

    def _next(self, key: str, refill) -> object:
        buf = self._buf.get(key)
        if not buf:
            buf = refill(self.BUFFER)
            buf.reverse()
            self._buf[key] = buf
        return buf.pop()

    def zipf_ranks(self, n: int, shift: int, size: int) -> np.ndarray:
        u = self.gen.random(size)
        x = shift * np.expm1(u * np.log1p(n / shift))
        return np.minimum(x.astype(np.int64), n - 1)

    def _categorical(self, key: str, cum: np.ndarray) -> int:
        def refill(size: int) -> list:
            bits = self.gen.integers(0, 2**63 - 1, size, dtype=np.int64).astype(np.uint64)
            return pick(bits, cum).tolist()

        return self._next(key, refill)

    # ---- keys ------------------------------------------------------------------------------
    def user_id(self) -> int:
        m = self.m

        def refill(size: int) -> list:
            ranks = self.zipf_ranks(m.spec.users, m.spec.user_skew_shift, size)
            return np.asarray(m.user_ids)[ranks].tolist()

        return self._next("user", refill)

    def product(self) -> tuple[int, int]:
        """(product_id, catalog price) of a product drawn by popularity."""
        m = self.m

        def refill(size: int) -> list:
            idx = m.permutation.index(self.zipf_ranks(m.spec.products, m.spec.product_skew_shift, size))
            return list(zip((idx + 1).tolist(), m.prices[idx].tolist(), strict=True))

        return self._next("product", refill)

    def product_id(self) -> int:
        return self.product()[0]

    def recent_order(self) -> tuple[int, int]:
        """(order_id, created_at ms) of a dataset order, newest orders most likely."""
        m = self.m
        n = m.spec.orders

        def refill(size: int) -> list:
            k = (n - 1) - self.zipf_ranks(n, m.order_shift, size)
            created = order_times(m.spec.seed, k, n)
            return list(zip((k + 1).tolist(), created.tolist(), strict=True))

        return self._next("order", refill)

    def uniform(self, n: int) -> int:
        return int(self.gen.integers(0, n))

    # ---- workload parameters -----------------------------------------------------------------
    def history_query(self) -> tuple[int, str, int, int]:
        """(user_id, status, from_ms, to_ms) for the W2 order-history query."""
        status = _HISTORY_STATUSES[self._categorical("status", _HISTORY_CUM)]
        lo, hi = _HISTORY_WINDOWS[self.uniform(len(_HISTORY_WINDOWS))]
        return self.user_id(), status, lo, hi

    def new_price(self, base_price: int) -> int:
        lo, hi = PRICE_CHANGE_PCT
        return max(1, base_price * (lo + self.uniform(hi - lo + 1)) // 100)

    def restock_quantity(self) -> int:
        return RESTOCK_MIN + self.uniform(RESTOCK_MAX - RESTOCK_MIN + 1)

    def item_count(self) -> int:
        return self._categorical("items", ITEM_COUNT_CUM) + 1

    def quantity(self) -> int:
        return self._categorical("qty", QTY_CUM) + 1

    def payment_method(self) -> str:
        return PAYMENT_METHODS[self._categorical("payment", PAYMENT_CUM) + 1]

    def address(self) -> Address:
        return self.m.addresses[self.uniform(len(self.m.addresses))]

    def line(self, line_no: int, exclude: set[int]) -> Line:
        """A line for a product not in `exclude` (an order lists each product once)."""
        for _ in range(64):
            pid, price = self.product()
            if pid not in exclude:
                return Line(line_no, pid, self.quantity(), price)
        while True:  # pathological skew on a tiny catalog: fall back to uniform picks
            j = self.uniform(self.m.spec.products)
            if j + 1 not in exclude:
                return Line(line_no, j + 1, self.quantity(), int(self.m.prices[j]))

    def lines(self, count: int) -> list[Line]:
        count = min(count, MAX_LINES, self.m.spec.products)
        out: list[Line] = []
        seen: set[int] = set()
        for no in range(1, count + 1):
            line = self.line(no, seen)
            seen.add(line.product_id)
            out.append(line)
        return out


def now_ms() -> int:
    """Event time of rows written by the benchmark: wall clock, never inside the dataset
    window, so new orders land in the 'future' partition on every engine."""
    return max(int(time.time() * 1000), DATASET_END_MS)
