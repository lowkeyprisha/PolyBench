"""Log-linear latency histogram with the HdrHistogram bucket layout.

Values are integer microseconds. Values below 2**11 get one bucket each; above that,
every power-of-two range is split into 1024 equal sub-buckets, so any recorded value
is known to within 1/1024 (~0.1%, three significant digits) at every magnitude, from
1 microsecond to hours, in a few hundred non-empty buckets.

Why not keep raw samples: a 128-client run records millions of operations. Merging
histograms across threads, processes and seconds is exact (bucket counts add),
while merging percentiles is not.

Percentiles follow HdrHistogram's convention: the value at quantile q is the
highest value equivalent to the bucket holding the ceil(q * count)-th smallest
sample (never above the exact recorded maximum), so reported percentiles are
conservative by at most one bucket width.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping
from typing import Any

SUB_BUCKET_BITS = 11
_FULL = 1 << SUB_BUCKET_BITS          # 2048: values below this are exact
_HALF_BITS = SUB_BUCKET_BITS - 1      # 10: sub-buckets per power-of-two range = 1024

# Quantiles reported everywhere (key -> quantile).
QUANTILES: dict[str, float] = {"p50": 0.50, "p90": 0.90, "p95": 0.95, "p99": 0.99, "p999": 0.999}


def bucket_index(value: int) -> int:
    if value < _FULL:
        return value if value > 0 else 0
    shift = value.bit_length() - SUB_BUCKET_BITS
    return (shift << _HALF_BITS) + (value >> shift)


def bucket_bounds(index: int) -> tuple[int, int]:
    """Lowest and highest value that map to bucket `index`."""
    if index < _FULL:
        return index, index
    shift = (index >> _HALF_BITS) - 1
    mantissa = index - (shift << _HALF_BITS)
    return mantissa << shift, ((mantissa + 1) << shift) - 1


class Histogram:
    """Sparse log-linear histogram of non-negative integers (microseconds)."""

    __slots__ = ("counts", "count", "total", "min", "max")

    def __init__(self) -> None:
        self.counts: dict[int, int] = {}
        self.count = 0
        self.total = 0
        self.min: int | None = None
        self.max = 0

    def record(self, value: int) -> None:
        if value < 0:
            value = 0
        i = value if value < _FULL else (
            ((value.bit_length() - SUB_BUCKET_BITS) << _HALF_BITS) + (value >> (value.bit_length() - SUB_BUCKET_BITS)))
        counts = self.counts
        counts[i] = counts.get(i, 0) + 1
        self.count += 1
        self.total += value
        if value > self.max:
            self.max = value
        if self.min is None or value < self.min:
            self.min = value

    def merge(self, other: Histogram) -> Histogram:
        counts = self.counts
        for i, c in other.counts.items():
            counts[i] = counts.get(i, 0) + c
        self.count += other.count
        self.total += other.total
        self.max = max(self.max, other.max)
        if other.min is not None and (self.min is None or other.min < self.min):
            self.min = other.min
        return self

    @classmethod
    def merged(cls, hists: Iterable[Histogram]) -> Histogram:
        out = cls()
        for h in hists:
            out.merge(h)
        return out

    def value_at_quantile(self, q: float) -> int | None:
        if self.count == 0:
            return None
        if q >= 1.0:
            return self.max
        rank = max(1, math.ceil(q * self.count))
        seen = 0
        for i in sorted(self.counts):
            seen += self.counts[i]
            if seen >= rank:
                return min(bucket_bounds(i)[1], self.max)
        return self.max

    def mean(self) -> float | None:
        return self.total / self.count if self.count else None

    def summary_ms(self) -> dict[str, float | int | None]:
        """count, min, mean, p50..p99.9, max in milliseconds (3 decimals = microseconds)."""
        def ms(us: float | None) -> float | None:
            return None if us is None else round(us / 1000.0, 3)

        out: dict[str, float | int | None] = {"count": self.count, "min": ms(self.min), "mean": ms(self.mean())}
        sorted_idx = sorted(self.counts)
        targets = sorted((max(1, math.ceil(q * self.count)), key) for key, q in QUANTILES.items()) if self.count else []
        values: dict[str, float | None] = {key: None for key in QUANTILES}
        seen, t = 0, 0
        for i in sorted_idx:
            seen += self.counts[i]
            while t < len(targets) and seen >= targets[t][0]:
                values[targets[t][1]] = ms(min(bucket_bounds(i)[1], self.max))
                t += 1
            if t == len(targets):
                break
        out.update(values)
        out["max"] = ms(self.max) if self.count else None
        return out

    # ---- serialisation: sparse [index, count] pairs ------------------------------------
    def to_dict(self) -> dict[str, Any]:
        return {
            "unit": "us",
            "sub_bucket_bits": SUB_BUCKET_BITS,
            "count": self.count,
            "sum": self.total,
            "min": self.min,
            "max": self.max,
            "buckets": [[i, self.counts[i]] for i in sorted(self.counts)],
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Histogram:
        if data.get("sub_bucket_bits", SUB_BUCKET_BITS) != SUB_BUCKET_BITS or data.get("unit", "us") != "us":
            raise ValueError("histogram layout mismatch")
        h = cls()
        h.counts = {int(i): int(c) for i, c in data["buckets"]}
        h.count = int(data["count"])
        h.total = int(data["sum"])
        h.min = None if data.get("min") is None else int(data["min"])
        h.max = int(data.get("max") or 0)
        if sum(h.counts.values()) != h.count:
            raise ValueError("histogram bucket counts do not add up to its count")
        return h

    def __eq__(self, other: object) -> bool:
        return (isinstance(other, Histogram) and self.counts == other.counts and self.count == other.count
                and self.total == other.total and self.min == other.min and self.max == other.max)

    def __repr__(self) -> str:
        return f"Histogram(count={self.count}, max={self.max}us)"
