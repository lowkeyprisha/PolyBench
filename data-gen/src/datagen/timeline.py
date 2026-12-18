"""When orders happen: a deterministic order-intensity model over the 24-month window.

Intensity is an integer weight per (day, hour) cell:

    weight[d, h] = trend[d] * weekday[d] * season[d] * hour_of_day[h] * RESOLUTION

  trend        +60% linear growth over the two years
  weekday      weekend peak (Sat +15%, Sun +12%)
  season       Black Friday -> Cyber Monday spikes, December ramp, holiday trough,
               January slump, summer and Singles' Day sales, Valentine's week
  hour_of_day  diurnal curve in UTC: trough 03:00-05:00, peak 19:00-20:00

Order k of N gets the point at cumulative mass m_k = (k * M + r_k) // N, with r_k a
random integer in [0, M), M the total mass. This is stratified sampling from the
intensity, done in exact integer arithmetic: timestamps follow the intensity, and
created_at is non-decreasing in k, so order ids are allocated in time order (as an
OLTP system would) with no sort.
"""

from __future__ import annotations

from datetime import date, timedelta

import numpy as np
from polybench_common.domain import DATASET_END_MS, DATASET_START_MS

from .hashing import Stream, below, hash64

HOUR_MS = 3_600_000
DAY_MS = 24 * HOUR_MS
FIRST_DAY = date(2024, 1, 1)
DAYS = (DATASET_END_MS - DATASET_START_MS) // DAY_MS  # 731 (2024 is a leap year)
RESOLUTION = 64  # finer cells -> ~1 ms timestamp resolution at all scales

# Diurnal profile (UTC), per-mille-ish integers.
HOUR_WEIGHTS = (30, 22, 16, 12, 10, 12, 18, 28, 38, 45, 50, 54,
                56, 55, 54, 55, 58, 62, 68, 72, 70, 60, 48, 37)
# Monday .. Sunday, per-mille.
WEEKDAY_PERMILLE = (1000, 980, 970, 1000, 1050, 1150, 1120)


def _black_friday(year: int) -> date:
    first_nov = date(year, 11, 1)
    first_thursday = first_nov + timedelta(days=(3 - first_nov.weekday()) % 7)
    return first_thursday + timedelta(days=22)  # day after the 4th Thursday


def _season_permille(day: date) -> int:
    bf = _black_friday(day.year)
    cyber_monday = bf + timedelta(days=3)
    if bf <= day <= cyber_monday:
        return 2400
    if bf - timedelta(days=4) <= day < bf:
        return 1300
    if (day.month, day.day) == (11, 11):
        return 1400  # Singles' Day
    if day.month == 12:
        if day.day <= 21:
            return 1250
        if day.day <= 23:
            return 1100
        if day.day <= 26:
            return 750
        return 1050
    if day.month == 1 and day.day >= 2:
        return 900
    if day.month == 7 and 8 <= day.day <= 14 and day.weekday() in (1, 2):
        return 1800  # mid-July two-day sale (the Tuesday and Wednesday of that week)
    if day.month == 2 and 7 <= day.day <= 13:
        return 1100
    return 1000


def _day_weights() -> np.ndarray:
    weights = np.empty(DAYS, dtype=np.int64)
    for d in range(DAYS):
        day = FIRST_DAY + timedelta(days=d)
        trend = 1000 + (600 * d) // (DAYS - 1)
        w = trend * WEEKDAY_PERMILLE[day.weekday()] // 1000
        weights[d] = max(1, w * _season_permille(day) // 1000)
    return weights


DAY_WEIGHTS = _day_weights()
CELL_WEIGHTS = (DAY_WEIGHTS[:, None] * np.asarray(HOUR_WEIGHTS, dtype=np.int64)[None, :] * RESOLUTION).ravel()
CELL_CUM = np.cumsum(CELL_WEIGHTS)
TOTAL_MASS = int(CELL_CUM[-1])
for _arr in (DAY_WEIGHTS, CELL_WEIGHTS, CELL_CUM):
    _arr.flags.writeable = False


def max_orders() -> int:
    """Largest N for which (k * M + r) stays inside int64."""
    return (2**63 - 1) // TOTAL_MASS - 1


def order_times(seed: int, k: np.ndarray, n_orders: int) -> np.ndarray:
    """created_at (epoch ms) of orders k (global 0-based indices) out of n_orders."""
    if n_orders > max_orders():
        raise ValueError(f"{n_orders} orders exceed the time model's integer range ({max_orders()})")
    k = np.asarray(k, dtype=np.int64)
    r = below(hash64(seed, Stream.ORDER_TIME, k), TOTAL_MASS)
    mass = (k * TOTAL_MASS + r) // n_orders
    cell = np.searchsorted(CELL_CUM, mass, side="right")
    cell_start = CELL_CUM[cell] - CELL_WEIGHTS[cell]
    offset = ((mass - cell_start) * HOUR_MS) // CELL_WEIGHTS[cell]
    return DATASET_START_MS + cell * HOUR_MS + offset
