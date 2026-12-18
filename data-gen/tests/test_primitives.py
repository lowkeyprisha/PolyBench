"""Hashing, sampling, time model and spec arithmetic."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import numpy as np
import pytest
from polybench_common.domain import DATASET_END_MS, DATASET_START_MS

from datagen import timeline
from datagen.hashing import Stream, below, cumulative, hash64, mix64, pick, stream_key, zipf_cdf, zipf_rank
from datagen.spec import DatasetSpec, SpecError, parse_scale


def test_mix64_known_answers():
    # SplitMix64 reference: state 0 -> first output 0xE220A8397B1DCDAF.
    gamma = 0x9E3779B97F4A7C15
    assert mix64(gamma) == 0xE220A8397B1DCDAF
    assert mix64(2 * gamma & (2**64 - 1)) == 0x6E789E6AA1B965F4


def test_vector_hash_matches_scalar_reference():
    idx = np.array([0, 1, 2, 12345, 2**40 + 17], dtype=np.int64)
    key = stream_key(99, Stream.ORDER_USER)
    expected = [mix64((int(i) * 0x9E3779B97F4A7C15 + key) & (2**64 - 1)) for i in idx]
    assert hash64(99, Stream.ORDER_USER, idx).tolist() == expected


def test_streams_and_seeds_are_independent():
    idx = np.arange(1000, dtype=np.int64)
    a = hash64(1, Stream.ORDER_USER, idx)
    assert not np.array_equal(a, hash64(1, Stream.ORDER_TIME, idx))
    assert not np.array_equal(a, hash64(2, Stream.ORDER_USER, idx))
    assert np.array_equal(a, hash64(1, Stream.ORDER_USER, idx))


def test_below_and_pick_ranges_and_weights():
    bits = hash64(5, Stream.LINE_QTY, np.arange(200_000, dtype=np.int64))
    v = below(bits, 7)
    assert v.min() == 0 and v.max() == 6
    cum = cumulative([1, 0, 3])
    picked = pick(bits, cum)
    assert set(np.unique(picked).tolist()) == {0, 2}  # zero weight is never drawn
    share = (picked == 2).mean()
    assert 0.74 < share < 0.76


def test_cumulative_rejects_bad_weights():
    with pytest.raises(ValueError):
        cumulative([0, 0])
    with pytest.raises(ValueError):
        cumulative([1, -1, 3])


@pytest.mark.parametrize("n", [1_000, 100_000])
def test_zipf_mandelbrot_shape_is_scale_invariant(n):
    shift = max(1, n // 1000)
    ranks = zipf_rank(hash64(3, Stream.ORDER_USER, np.arange(400_000, dtype=np.int64)), n, shift)
    counts = np.sort(np.bincount(ranks, minlength=n))[::-1]
    top10 = counts[: n // 10].sum() / counts.sum()
    top1 = counts[: n // 100].sum() / counts.sum()
    assert 0.62 < top10 < 0.72  # ln(101)/ln(1001) = 0.668
    assert 0.30 < top1 < 0.40   # ln(11)/ln(1001) = 0.347
    assert ranks.min() >= 0 and ranks.max() < n


def test_zipf_cdf_fits_int64():
    cdf = zipf_cdf(10_000_000, 10_000)
    assert cdf[-1] < 2**62 and np.all(np.diff(cdf) > 0)


def test_timeline_window_and_capacity():
    assert timeline.DAYS == 731
    assert timeline.max_orders() >= 100_000_000  # scale 10
    k = np.arange(0, 50_000, dtype=np.int64)
    t = timeline.order_times(1, k, 50_000)
    assert t.min() >= DATASET_START_MS and t.max() < DATASET_END_MS
    assert np.all(np.diff(t) >= 0)  # ids are allocated in time order


def test_timeline_seasonality():
    w = timeline.DAY_WEIGHTS
    day = lambda d: (d - timeline.FIRST_DAY).days  # noqa: E731
    assert timeline._black_friday(2024) == date(2024, 11, 29)
    assert timeline._black_friday(2025) == date(2025, 11, 28)
    assert w[day(date(2024, 11, 29))] > 2 * w[day(date(2024, 11, 14))]
    assert w[day(date(2025, 12, 25))] < w[day(date(2025, 12, 10))]
    assert w[-1] > w[0]  # growth trend


def test_order_volume_follows_intensity():
    n = 200_000
    t = timeline.order_times(11, np.arange(n, dtype=np.int64), n)
    per_day = np.bincount((t - DATASET_START_MS) // timeline.DAY_MS, minlength=timeline.DAYS)
    expected = timeline.DAY_WEIGHTS / timeline.DAY_WEIGHTS.sum() * n
    assert np.abs(per_day - expected).max() < 3  # stratified: within a couple of orders per day


def test_spec_counts():
    s = DatasetSpec.build("1", 42)
    assert (s.orders, s.users, s.products) == (10_000_000, 1_000_000, 100_000)
    assert DatasetSpec.build("0.001", 1).orders == 10_000
    assert DatasetSpec.build("0.1", 1).orders == 1_000_000
    assert DatasetSpec.build(0.01, 1).scale == "0.01"
    assert DatasetSpec.build("1.0", 1).scale == "1"
    tiny = DatasetSpec.build("0.00001", 1)
    assert (tiny.orders, tiny.users, tiny.products) == (1000, 1000, 1000)


@pytest.mark.parametrize("bad", ["0", "-1", "11", "abc", "nan", "inf"])
def test_spec_rejects_bad_scale(bad):
    with pytest.raises(SpecError):
        parse_scale(bad)


def test_spec_rejects_bad_seed():
    with pytest.raises(SpecError):
        DatasetSpec.build("0.01", -1)
    with pytest.raises(SpecError):
        DatasetSpec.build("0.01", 2**63)


def test_spec_roundtrip():
    s = DatasetSpec.build(Decimal("0.25"), 9)
    assert DatasetSpec.from_dict(s.to_dict()) == s
