"""Counter-based randomness: every generated value has an address.

A value is a pure function of (seed, stream, index): SplitMix64's output function
applied to seed_key + index * golden_gamma, the same construction SplitMix64 uses
for its sequence. Nothing depends on generation order, so any row can be produced
independently, in any process, in any batch size, with identical results.

Only integer arithmetic touches the random bits. Categorical draws compare integers
against integer cumulative weights; no floating-point operation (whose last bit can
differ between CPUs, SIMD paths and libm builds) influences any generated value.
That is what makes datasets bit-identical across machines, not merely "seeded".
"""

from __future__ import annotations

from enum import IntEnum
from functools import lru_cache

import numpy as np

_MASK64 = (1 << 64) - 1
_GAMMA = 0x9E3779B97F4A7C15
_C1 = 0xBF58476D1CE4E5B9
_C2 = 0x94D049BB133111EB
_U30, _U27, _U31 = np.uint64(30), np.uint64(27), np.uint64(31)
_UC1, _UC2, _UGAMMA = np.uint64(_C1), np.uint64(_C2), np.uint64(_GAMMA)


class Stream(IntEnum):
    """One independent random stream per generated attribute. Never renumber."""

    ORDER_TIME = 1
    ORDER_USER = 2
    ORDER_ITEM_COUNT = 3
    ORDER_STATUS = 4
    ORDER_PAYMENT = 5
    ORDER_UPDATED = 6
    ORDER_RETURN_LAG = 7
    ORDER_SHIP_AWAY = 8
    ORDER_SHIP_CITY = 9
    ORDER_POSTAL = 10
    LINE_PRODUCT = 11
    LINE_QTY = 12
    LINE_DISCOUNT = 13
    USER_COUNTRY = 20
    USER_CITY = 21
    USER_FIRST = 22
    USER_LAST = 23
    USER_DOMAIN = 24
    USER_TIER = 25
    USER_SIGNUP = 26
    PRODUCT_CATEGORY = 30
    PRODUCT_PRICE = 31
    PRODUCT_CREATED = 32
    PRODUCT_BRAND = 33
    PRODUCT_NOUN = 34
    PRODUCT_ADJECTIVE = 35
    PRODUCT_MODEL = 36
    PRODUCT_ATTR = 37
    PRODUCT_TEXT = 38
    PRODUCT_PERMUTATION = 39
    STOCK_BASE = 40
    STOCK_RESTOCK = 41
    STOCK_ADJUST = 42


def mix64(z: int) -> int:
    """SplitMix64 output function on a Python int (reference for the vector version)."""
    z &= _MASK64
    z = ((z ^ (z >> 30)) * _C1) & _MASK64
    z = ((z ^ (z >> 27)) * _C2) & _MASK64
    return z ^ (z >> 31)


@lru_cache(maxsize=4096)
def stream_key(seed: int, stream: int) -> int:
    return mix64(mix64(seed & _MASK64) ^ ((stream * _GAMMA) & _MASK64))


def hash64(seed: int, stream: int, index: np.ndarray | int) -> np.ndarray:
    """uint64 random bits for each index (indices are non-negative int64)."""
    z = np.asarray(index, dtype=np.int64).astype(np.uint64)  # copy: mutated in place below
    z *= _UGAMMA
    z += np.uint64(stream_key(seed, stream))
    z ^= z >> _U30
    z *= _UC1
    z ^= z >> _U27
    z *= _UC2
    z ^= z >> _U31
    return z


def below(bits: np.ndarray, n: int | np.ndarray) -> np.ndarray:
    """Integers in [0, n) (n may be a per-element array). Modulo bias <= n / 2**64."""
    if isinstance(n, np.ndarray):
        return (bits % n.astype(np.uint64)).astype(np.int64)
    return (bits % np.uint64(n)).astype(np.int64)


def cumulative(weights: list[int] | tuple[int, ...] | np.ndarray) -> np.ndarray:
    cum = np.cumsum(np.asarray(weights, dtype=np.int64))
    if cum.size == 0 or cum[-1] <= 0 or np.any(np.asarray(weights) < 0):
        raise ValueError("weights must be non-negative with a positive total")
    return cum


def pick(bits: np.ndarray, cum: np.ndarray) -> np.ndarray:
    """Categorical draw: index i with probability weight[i] / total (zero weights never drawn)."""
    r = (bits % np.uint64(cum[-1])).astype(np.int64)
    return np.searchsorted(cum, r, side="right").astype(np.int64)


@lru_cache(maxsize=8)
def zipf_cdf(n: int, shift: int) -> np.ndarray:
    """Integer cumulative weights of a Zipf-Mandelbrot law with exponent 1: w(k) ~ 1/(k + shift)."""
    if n <= 0 or shift <= 0:
        raise ValueError("n and shift must be positive")
    k = np.arange(n, dtype=np.int64)
    cdf = np.cumsum((1 << 40) // (k + shift))
    cdf.flags.writeable = False
    return cdf


def zipf_rank(bits: np.ndarray, n: int, shift: int) -> np.ndarray:
    """Popularity rank in [0, n), rank 0 being the most popular."""
    return pick(bits, zipf_cdf(n, shift))
