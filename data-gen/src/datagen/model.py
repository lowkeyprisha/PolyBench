"""Entity attribute functions shared by the plan (pass 1) and the row builders (pass 2).

Every function maps global entity indices to attributes with integer math over
hash64 bits, so pass 1 and pass 2 (and every worker process) agree exactly.

Indexing conventions: entity indices are 0-based (rank r, product index j, order
index k); stored ids are 1-based (product_id = j + 1, order_id = k + 1). User ids
are assigned by signup time, so they come from the plan (rank -> id).
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import UTC, datetime

import numpy as np
from polybench_common.domain import DATASET_END_MS, DATASET_START_MS, ORDER_STATUSES

from . import vocab
from .hashing import Stream, below, cumulative, hash64, pick, stream_key, zipf_rank
from .timeline import DAY_MS, HOUR_MS, order_times

MINUTE_MS = 60_000

# Users sign up at most SIGNUP_LAG_MAX before their first order, so the user base
# grows over [SIGNUP_START, DATASET_END); users who never order sign up uniformly over
# the same span. All products are created before the dataset window, so every
# product exists before its first possible sale.
SIGNUP_LAG_MAX = 300 * DAY_MS
SIGNUP_START_MS = DATASET_START_MS - SIGNUP_LAG_MAX
CATALOG_START_MS = int(datetime(2022, 1, 1, tzinfo=UTC).timestamp()) * 1000

# ---- geography -------------------------------------------------------------------
COUNTRY_CUM = cumulative([c.weight for c in vocab.COUNTRIES])
COUNTRY_CODES = tuple(c.code for c in vocab.COUNTRIES)
COUNTRY_CURRENCY = tuple(c.currency for c in vocab.COUNTRIES)
CITY_NAMES: tuple[str, ...] = tuple(city for c in vocab.COUNTRIES for city in c.cities)
CITY_OFFSET = np.cumsum([0] + [len(c.cities) for c in vocab.COUNTRIES])[:-1].astype(np.int64)
CITY_CUMS = tuple(cumulative(vocab.city_weights(len(c.cities))) for c in vocab.COUNTRIES)


def city_in_country(bits: np.ndarray, country: np.ndarray) -> np.ndarray:
    """Global city index (into CITY_NAMES), weighted towards each country's big cities."""
    city = np.empty(country.size, dtype=np.int64)
    for ci in np.unique(country):
        mask = country == ci
        city[mask] = CITY_OFFSET[ci] + pick(bits[mask], CITY_CUMS[ci])
    return city


def user_home(seed: int, rank: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """(country index, global city index) of users, by popularity rank."""
    country = pick(hash64(seed, Stream.USER_COUNTRY, rank), COUNTRY_CUM)
    return country, city_in_country(hash64(seed, Stream.USER_CITY, rank), country)


def user_tier(seed: int, rank: np.ndarray, n_users: int) -> np.ndarray:
    """Loyalty tier index into TIERS, correlated with buying activity (rank)."""
    r = below(hash64(seed, Stream.USER_TIER, rank), 1000)
    premium_cut, plus_cut = n_users * 2 // 100, n_users * 15 // 100
    tier = np.where(r < 10, 2, np.where(r < 50, 1, 0))  # long tail: 1% premium, 4% plus
    head = rank < premium_cut
    tier[head] = np.where(r[head] < 850, 2, 1)
    mid = (rank >= premium_cut) & (rank < plus_cut)
    tier[mid] = np.where(r[mid] < 800, 1, 0)
    return tier


# ---- catalog ---------------------------------------------------------------------------
CATEGORY_CUM = cumulative([c.weight for c in vocab.CATEGORIES])
PRICE_VALUES = tuple(np.asarray([p for p, _ in c.prices], dtype=np.int64) for c in vocab.CATEGORIES)
PRICE_CUMS = tuple(cumulative([w for _, w in c.prices]) for c in vocab.CATEGORIES)


def product_static(seed: int, j: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """(category index, price_cents) of products by 0-based index."""
    category = pick(hash64(seed, Stream.PRODUCT_CATEGORY, j), CATEGORY_CUM)
    price = np.empty(j.size, dtype=np.int64)
    bits = hash64(seed, Stream.PRODUCT_PRICE, j)
    for ci in np.unique(category):
        mask = category == ci
        price[mask] = PRICE_VALUES[ci][pick(bits[mask], PRICE_CUMS[ci])]
    return category, price


def product_created(seed: int, j: np.ndarray, n_products: int) -> np.ndarray:
    """Catalog creation times in [CATALOG_START, DATASET_START), non-decreasing in j."""
    span = DATASET_START_MS - CATALOG_START_MS
    r = below(hash64(seed, Stream.PRODUCT_CREATED, j), span)
    return CATALOG_START_MS + (np.asarray(j, dtype=np.int64) * span + r) // n_products


@dataclass(frozen=True)
class ProductPermutation:
    """Bijection popularity rank -> product index: an affine map with a golden-ratio stride.

    Best sellers are scattered across the id space instead of clustering at low ids,
    so hot rows don't share B-tree pages by construction.
    """

    n: int
    a: int
    b: int

    @classmethod
    def build(cls, seed: int, n: int) -> ProductPermutation:
        a = max(1, (n * 0x9E3779B97F4A7C15) >> 64)
        while math.gcd(a, n) != 1:
            a += 1
        return cls(n=n, a=a, b=stream_key(seed, Stream.PRODUCT_PERMUTATION) % n)

    def index(self, rank: np.ndarray) -> np.ndarray:
        return (np.asarray(rank, dtype=np.int64) * self.a + self.b) % self.n


# ---- orders ---------------------------------------------------------------------------------
STATUS = {name: i for i, name in enumerate(ORDER_STATUSES)}
CART, RETURNED = STATUS["cart"], STATUS["returned"]
SALE_STATUS_IDX = np.asarray([STATUS[s] for s in ("paid", "shipped", "delivered", "returned")])

ITEM_COUNT_CUM = cumulative([420, 240, 140, 80, 50, 30, 20, 20])  # 1..8 lines, mean 2.37
MAX_LINES = 8
QTY_CUM = cumulative([720, 170, 60, 30, 20])  # quantity 1..5, mean 1.46
DISCOUNT_PCT = np.asarray([0, 5, 10, 20], dtype=np.int64)
DISCOUNT_CUM = cumulative([800, 80, 70, 50])
# Payment methods after 'none' (carts have not been paid): card, paypal, apple_pay,
# gift_card, bank_transfer.
PAYMENT_CUM = cumulative([580, 180, 120, 40, 80])

# Status mix by order age (DATASET_END - created_at): recent orders are still moving
# through the pipeline, old ones have settled. Columns follow ORDER_STATUSES:
#                  cart pending paid shipped delivered cancelled returned
AGE_BAND_EDGES = np.asarray([1 * DAY_MS, 3 * DAY_MS, 10 * DAY_MS, 40 * DAY_MS], dtype=np.int64)
STATUS_CUMS = (
    cumulative([300, 250, 350, 100, 0, 0, 0]),     # < 1 day
    cumulative([200, 80, 250, 450, 20, 0, 0]),     # 1-3 days
    cumulative([120, 20, 30, 380, 420, 30, 0]),    # 3-10 days
    cumulative([80, 0, 0, 10, 850, 40, 20]),       # 10-40 days
    cumulative([60, 0, 0, 0, 850, 40, 50]),        # >= 40 days
)
# updated_at - created_at per status, [lo, hi) ms; capped at 3/4 of the order's age so
# updated_at stays inside the window. 'returned' uses the return lag instead.
UPDATE_LAG_LO = np.asarray([0, 0, MINUTE_MS, DAY_MS, 2 * DAY_MS, HOUR_MS, 0], dtype=np.int64)
UPDATE_LAG_HI = np.asarray([2 * HOUR_MS, 30 * MINUTE_MS, 15 * MINUTE_MS, 3 * DAY_MS, 8 * DAY_MS,
                            48 * HOUR_MS, 1], dtype=np.int64)
RETURN_LAG_MIN = 3 * DAY_MS
RETURN_LAG_MAX = 30 * DAY_MS

_PRODUCT_ATTEMPTS = 32  # per line: Zipf draws first, then uniform redraws
_ZIPF_ATTEMPTS = 8


@dataclass
class OrderCore:
    """Numeric core of a block of orders and their lines (no strings)."""

    k: np.ndarray            # global 0-based order index
    created: np.ndarray      # epoch ms
    updated: np.ndarray      # epoch ms; for returned orders, the return time
    user_rank: np.ndarray
    status: np.ndarray       # index into ORDER_STATUSES
    payment: np.ndarray      # index into PAYMENT_METHODS
    item_count: np.ndarray
    total: np.ndarray        # cents, = sum(quantity * unit_price) of the order's lines
    offsets: np.ndarray      # first line of each order in the line arrays
    line_order: np.ndarray   # local order index of each line
    line_no: np.ndarray      # 1-based
    product_index: np.ndarray
    qty: np.ndarray
    unit_price: np.ndarray

    @property
    def order_id(self) -> np.ndarray:
        return self.k + 1

    @property
    def amount(self) -> np.ndarray:
        return self.qty * self.unit_price

    def sale_line_mask(self) -> np.ndarray:
        return np.isin(self.status, SALE_STATUS_IDX)[self.line_order]


@dataclass(frozen=True)
class OrderModel:
    """What an order block depends on: the spec's counts plus the product price list."""

    seed: int
    n_orders: int
    n_users: int
    user_shift: int
    n_products: int
    product_shift: int
    prices: np.ndarray
    permutation: ProductPermutation

    @classmethod
    def build(cls, spec) -> OrderModel:
        j = np.arange(spec.products, dtype=np.int64)
        _, prices = product_static(spec.seed, j)
        return cls(seed=spec.seed, n_orders=spec.orders, n_users=spec.users,
                   user_shift=spec.user_skew_shift, n_products=spec.products,
                   product_shift=spec.product_skew_shift, prices=prices,
                   permutation=ProductPermutation.build(spec.seed, spec.products))

    def core(self, k0: int, k1: int) -> OrderCore:
        seed = self.seed
        k = np.arange(k0, k1, dtype=np.int64)
        n = k.size
        created = order_times(seed, k, self.n_orders)
        age = DATASET_END_MS - created
        user_rank = zipf_rank(hash64(seed, Stream.ORDER_USER, k), self.n_users, self.user_shift)
        item_count = pick(hash64(seed, Stream.ORDER_ITEM_COUNT, k), ITEM_COUNT_CUM) + 1

        band = np.searchsorted(AGE_BAND_EDGES, age, side="right")
        status_bits = hash64(seed, Stream.ORDER_STATUS, k)
        status = np.empty(n, dtype=np.int64)
        for b, cum in enumerate(STATUS_CUMS):
            mask = band == b
            status[mask] = pick(status_bits[mask], cum)
        payment = np.where(status == CART, 0, pick(hash64(seed, Stream.ORDER_PAYMENT, k), PAYMENT_CUM) + 1)

        lo, hi = UPDATE_LAG_LO[status], UPDATE_LAG_HI[status]
        lag = np.minimum(lo + below(hash64(seed, Stream.ORDER_UPDATED, k), hi - lo), age * 3 // 4)
        returned = status == RETURNED
        if returned.any():
            ret_hi = np.minimum(RETURN_LAG_MAX, age[returned] - DAY_MS)
            lag[returned] = RETURN_LAG_MIN + below(
                hash64(seed, Stream.ORDER_RETURN_LAG, k[returned]), ret_hi - RETURN_LAG_MIN)
        updated = np.minimum(created + lag, DATASET_END_MS - 1)

        offsets = np.cumsum(item_count) - item_count
        n_lines = int(item_count.sum())
        line_order = np.repeat(np.arange(n, dtype=np.int64), item_count)
        line_no = np.arange(n_lines, dtype=np.int64) - offsets[line_order] + 1
        line_key = k[line_order] * 16 + line_no
        rank = self._distinct_products(line_key, line_order, line_no)
        product_index = self.permutation.index(rank)
        qty = pick(hash64(seed, Stream.LINE_QTY, line_key), QTY_CUM) + 1
        pct = DISCOUNT_PCT[pick(hash64(seed, Stream.LINE_DISCOUNT, line_key), DISCOUNT_CUM)]
        unit_price = np.maximum(1, self.prices[product_index] * (100 - pct) // 100)
        total = np.add.reduceat(qty * unit_price, offsets) if n else np.zeros(0, dtype=np.int64)
        return OrderCore(k=k, created=created, updated=updated, user_rank=user_rank, status=status,
                         payment=payment, item_count=item_count, total=total, offsets=offsets,
                         line_order=line_order, line_no=line_no, product_index=product_index,
                         qty=qty, unit_price=unit_price)

    def _distinct_products(self, line_key: np.ndarray, line_order: np.ndarray,
                           line_no: np.ndarray) -> np.ndarray:
        """Popularity ranks, redrawn until no order lists the same product twice.

        A clash keeps the lower line_no and redraws the later line with the next
        attempt's bits, so the outcome depends only on the line's address.
        """
        n, shift, seed = self.n_products, self.product_shift, self.seed
        attempt = np.zeros(line_key.size, dtype=np.int64)
        rank = zipf_rank(hash64(seed, Stream.LINE_PRODUCT, line_key * _PRODUCT_ATTEMPTS), n, shift)
        for _ in range(_PRODUCT_ATTEMPTS):
            order = np.lexsort((line_no, rank, line_order))
            so, sr = line_order[order], rank[order]
            clash = np.zeros(order.size, dtype=bool)
            clash[1:] = (so[1:] == so[:-1]) & (sr[1:] == sr[:-1])
            if not clash.any():
                return rank
            redo = order[clash]
            attempt[redo] += 1
            if attempt[redo].max() >= _PRODUCT_ATTEMPTS:
                break
            bits = hash64(seed, Stream.LINE_PRODUCT, line_key[redo] * _PRODUCT_ATTEMPTS + attempt[redo])
            rank[redo] = np.where(attempt[redo] < _ZIPF_ATTEMPTS, zipf_rank(bits, n, shift), below(bits, n))
        raise RuntimeError("could not draw distinct products for an order (catalog too small?)")
