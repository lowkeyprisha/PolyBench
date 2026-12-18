"""Host stall detection (polybench_common.stalls)."""

from __future__ import annotations

import time

from polybench_common import stalls
from polybench_common.stalls import StallMonitor


def test_quiet_host_is_valid():
    with StallMonitor(interval_s=0.01, threshold_s=1.0) as m:
        time.sleep(0.15)
    assert m.valid and m.report()["stalls"] == [] and m.max_gap_s < 1.0


def test_suspend_is_detected(monkeypatch):
    real = stalls._suspend_aware_clock
    jumped = {"done": False, "calls": 0}

    def clock() -> float:
        jumped["calls"] += 1
        if jumped["calls"] == 4 and not jumped["done"]:
            jumped["done"] = True
            monkeypatch.setattr(stalls, "_offset", 30.0, raising=False)
        return real() + getattr(stalls, "_offset", 0.0)

    monkeypatch.setattr(stalls, "_suspend_aware_clock", clock)
    with StallMonitor(interval_s=0.01, threshold_s=1.0) as m:
        while not jumped["done"] or jumped["calls"] < 8:
            time.sleep(0.01)
    report = m.report()
    assert not report["valid"]
    assert len(report["stalls"]) == 1 and 29.0 < report["stalls"][0]["gap_s"] < 31.0
    assert report["stalled_s"] == report["stalls"][0]["gap_s"]
