"""Run statistics: batch-means confidence intervals and steady-state checks.

Per-second samples of a benchmark are autocorrelated (a slow second is usually
followed by another), so a naive standard error over seconds is far too optimistic.
The batch-means method groups consecutive seconds into B equal batches, which are
close to independent when each batch is much longer than the correlation time, and
builds a Student-t interval from the B batch values:

    mean +- t(0.975, B-1) * stdev(batches) / sqrt(B)

The same batches give a spread for tail percentiles (p95/p99 per batch), which says
how reproducible a reported percentile is within the run.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from typing import Any

from .histogram import Histogram

# Two-sided 95% Student-t critical values by degrees of freedom.
_T975 = {
    1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262,
    10: 2.228, 11: 2.201, 12: 2.179, 13: 2.160, 14: 2.145, 15: 2.131, 16: 2.120, 17: 2.110,
    18: 2.101, 19: 2.093, 20: 2.086, 21: 2.080, 22: 2.074, 23: 2.069, 24: 2.064, 25: 2.060,
    26: 2.056, 27: 2.052, 28: 2.048, 29: 2.045, 30: 2.042, 40: 2.021, 60: 2.000, 120: 1.980,
}

DEFAULT_BATCHES = 10
MIN_SECONDS_PER_BATCH = 2


def t_critical(dof: int) -> float:
    if dof < 1:
        raise ValueError("degrees of freedom must be >= 1")
    # Between tabulated values, use the next smaller dof: its critical value is larger,
    # so the interval errs on the wide side.
    return _T975[max(d for d in _T975 if d <= dof)]


def mean_ci(values: Sequence[float]) -> dict[str, float | int | None]:
    """Mean, sample stdev, 95% CI half-width and relative half-width of `values`."""
    n = len(values)
    if n == 0:
        return {"n": 0, "mean": None, "stdev": None, "ci95": None, "rel_ci95": None}
    mean = sum(values) / n
    if n == 1:
        return {"n": 1, "mean": mean, "stdev": None, "ci95": None, "rel_ci95": None}
    var = sum((v - mean) ** 2 for v in values) / (n - 1)
    stdev = math.sqrt(var)
    half = t_critical(n - 1) * stdev / math.sqrt(n)
    return {"n": n, "mean": mean, "stdev": stdev, "ci95": half, "rel_ci95": (half / mean) if mean else None}


def batch_bounds(n_seconds: int, batches: int = DEFAULT_BATCHES) -> list[tuple[int, int]]:
    """Split seconds [0, n) into <= `batches` contiguous, nearly equal, non-empty batches."""
    b = min(batches, n_seconds // MIN_SECONDS_PER_BATCH)
    if b < 2:
        return []
    edges = [round(i * n_seconds / b) for i in range(b + 1)]
    return [(edges[i], edges[i + 1]) for i in range(b)]


def batch_means(ops_per_second: Sequence[int], hist_per_second: Sequence[Histogram | None],
                batches: int = DEFAULT_BATCHES) -> dict[str, Any]:
    """Throughput and tail-latency spread across batches of the measurement window."""
    n = len(ops_per_second)
    bounds = batch_bounds(n, batches)
    if not bounds:
        return {"batches": 0, "throughput_ops_s": mean_ci([]), "p95_ms": mean_ci([]), "p99_ms": mean_ci([])}
    tput, p95, p99 = [], [], []
    for lo, hi in bounds:
        tput.append(sum(ops_per_second[lo:hi]) / (hi - lo))
        merged = Histogram.merged(h for h in hist_per_second[lo:hi] if h is not None)
        if merged.count:
            p95.append(merged.value_at_quantile(0.95) / 1000.0)
            p99.append(merged.value_at_quantile(0.99) / 1000.0)
    return {
        "batches": len(bounds),
        "seconds_per_batch": n / len(bounds),
        "throughput_ops_s": mean_ci(tput),
        "p95_ms": mean_ci(p95),
        "p99_ms": mean_ci(p99),
        "throughput_by_batch": [round(v, 3) for v in tput],
    }


def steady_state(ops_per_second: Sequence[int]) -> dict[str, float | None]:
    """Relative throughput change from the first to the second half of the window,
    and the coefficient of variation of per-second throughput."""
    n = len(ops_per_second)
    if n < 4:
        return {"drift": None, "cv": None}
    half = n // 2
    first = sum(ops_per_second[:half]) / half
    second = sum(ops_per_second[n - half:]) / half
    overall = sum(ops_per_second) / n
    sd = math.sqrt(sum((v - overall) ** 2 for v in ops_per_second) / (n - 1))
    return {
        "drift": ((second - first) / overall) if overall else None,
        "cv": (sd / overall) if overall else None,
    }
