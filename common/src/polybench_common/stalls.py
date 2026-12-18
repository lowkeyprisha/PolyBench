"""Host stall detection for timed measurements.

A measurement is only valid if the host ran it continuously. Laptop sleep, VM
suspension or steal, and swap storms stop every thread in the process, and a timer
then charges the pause to whatever was in flight (one database commit appears to
take hours). StallMonitor runs a daemon thread that sleeps a short interval and
measures how late it wakes up, the technique of jHiccup. A wake-up late by more
than `threshold_s` means the whole process was stopped, so the measurement around
it is marked invalid instead of being reported as a slow database.

Lateness is measured on two clocks and the larger is used: a clock that counts
suspended time (CLOCK_BOOTTIME on Linux, QueryPerformanceCounter on Windows) and the
wall clock, which catches a suspended VM whose monotonic clocks stopped and was
re-synchronized on resume.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

DEFAULT_INTERVAL_S = 0.1
DEFAULT_THRESHOLD_S = 1.0


def _suspend_aware_clock() -> float:
    if hasattr(time, "CLOCK_BOOTTIME"):
        return time.clock_gettime(time.CLOCK_BOOTTIME)
    return time.perf_counter()


@dataclass
class Stall:
    at: str          # UTC time the process resumed
    gap_s: float     # how long the process was stopped beyond the sleep interval


@dataclass
class StallMonitor:
    interval_s: float = DEFAULT_INTERVAL_S
    threshold_s: float = DEFAULT_THRESHOLD_S
    stalls: list[Stall] = field(default_factory=list)
    max_gap_s: float = 0.0
    _stop: threading.Event = field(default_factory=threading.Event, repr=False)
    _thread: threading.Thread | None = field(default=None, repr=False)

    def _run(self) -> None:
        mono, wall = _suspend_aware_clock(), time.time()
        while not self._stop.wait(self.interval_s):
            mono2, wall2 = _suspend_aware_clock(), time.time()
            gap = max(mono2 - mono, wall2 - wall) - self.interval_s
            if gap > self.max_gap_s:
                self.max_gap_s = gap
            if gap > self.threshold_s:
                self.stalls.append(Stall(at=datetime.now(UTC).isoformat(timespec="seconds"), gap_s=round(gap, 3)))
            mono, wall = mono2, wall2

    def start(self) -> StallMonitor:
        self._thread = threading.Thread(target=self._run, name="stall-monitor", daemon=True)
        self._thread.start()
        return self

    def stop(self) -> StallMonitor:
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
        return self

    def __enter__(self) -> StallMonitor:
        return self.start()

    def __exit__(self, *exc: object) -> None:
        self.stop()

    @property
    def valid(self) -> bool:
        return not self.stalls

    @property
    def stalled_s(self) -> float:
        return round(sum(s.gap_s for s in self.stalls), 3)

    def report(self) -> dict[str, Any]:
        return {
            "valid": self.valid,
            "threshold_s": self.threshold_s,
            "max_gap_s": round(self.max_gap_s, 3),
            "stalled_s": self.stalled_s,
            "stalls": [{"at": s.at, "gap_s": s.gap_s} for s in self.stalls],
        }
