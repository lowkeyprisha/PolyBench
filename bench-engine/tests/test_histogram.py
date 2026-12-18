import math
import random

import numpy as np
import pytest
from benchengine.histogram import QUANTILES, Histogram, bucket_bounds, bucket_index


def test_buckets_are_contiguous_and_cover_every_value():
    prev_hi = -1
    for i in range(0, 40_000):
        lo, hi = bucket_bounds(i)
        assert lo == prev_hi + 1, i
        assert hi >= lo
        prev_hi = hi


@pytest.mark.parametrize("value", [0, 1, 2047, 2048, 2049, 4095, 4096, 10**6, 123_456_789, 2**40 + 12345])
def test_index_and_bounds_agree(value):
    lo, hi = bucket_bounds(bucket_index(value))
    assert lo <= value <= hi


def test_relative_error_is_three_significant_digits():
    rng = random.Random(7)
    for _ in range(20_000):
        v = int(math.exp(rng.uniform(0, 30)))
        lo, hi = bucket_bounds(bucket_index(v))
        assert (hi - lo) <= max(0, lo) / 1024 + 1e-9 or hi == lo


def test_percentiles_match_exact_order_statistics():
    rng = np.random.default_rng(3)
    values = np.maximum(1, rng.lognormal(mean=6.0, sigma=1.2, size=200_000)).astype(np.int64)
    h = Histogram()
    for v in values.tolist():
        h.record(v)
    s = np.sort(values)
    for q in QUANTILES.values():
        exact = int(s[max(1, math.ceil(q * s.size)) - 1])
        got = h.value_at_quantile(q)
        assert exact <= got <= exact + exact / 1024 + 1, (q, exact, got)
    assert h.value_at_quantile(1.0) == int(s[-1]) == h.max
    assert h.min == int(s[0])
    assert h.mean() == pytest.approx(values.mean())


def test_summary_matches_value_at_quantile():
    h = Histogram()
    for v in range(1, 50_001):
        h.record(v * 7)
    summary = h.summary_ms()
    for key, q in QUANTILES.items():
        assert summary[key] == round(h.value_at_quantile(q) / 1000, 3)
    assert summary["count"] == 50_000 and summary["max"] == 350.0


def test_merge_is_exact_and_serialisation_round_trips():
    rng = random.Random(11)
    parts = [Histogram() for _ in range(4)]
    whole = Histogram()
    for _ in range(10_000):
        v = rng.randrange(0, 5_000_000)
        parts[rng.randrange(4)].record(v)
        whole.record(v)
    merged = Histogram.merged(parts)
    assert merged == whole
    assert Histogram.from_dict(merged.to_dict()) == whole


def test_empty_histogram():
    h = Histogram()
    assert h.value_at_quantile(0.5) is None
    assert h.summary_ms()["p99"] is None and h.summary_ms()["count"] == 0


def test_from_dict_rejects_inconsistent_counts():
    d = Histogram().to_dict()
    d["count"] = 3
    with pytest.raises(ValueError):
        Histogram.from_dict(d)
