"""Matrix planning, and result assembly from real client recorders (in-memory store)."""

import json
import sqlite3
import time
from collections import Counter

import pytest
from benchengine.access import Sampler
from benchengine.client import Client, IdBlock, Recorder
from benchengine.histogram import Histogram
from benchengine.index import index_result, rebuild
from benchengine.runner import (
    Cell, RunConfig, Runner, _telemetry_summary, parse_cache_modes, parse_engines, parse_ints, plan_matrix,
    split_clients,
)
from benchengine.workloads import WORKLOADS
from polybench_common.results import write_result

from conftest import MemoryStore


def test_matrix_rotates_the_first_engine():
    cells = plan_matrix(["postgres", "mysql", "mongo"], ["W1", "W2"], [16, 64], ["warm"], 2)
    assert len(cells) == 3 * 2 * 2 * 2
    groups = [cells[i:i + 3] for i in range(0, len(cells), 3)]
    assert all({c.engine for c in g} == {"postgres", "mysql", "mongo"} for g in groups)
    assert all(len({(c.workload, c.concurrency, c.cache_mode, c.repetition) for c in g}) == 1 for g in groups)
    firsts = Counter(g[0].engine for g in groups)
    assert max(firsts.values()) - min(firsts.values()) <= 1
    assert [c.repetition for c in cells[:12]] == [1] * 12


@pytest.mark.parametrize("c, per, expected", [(16, 4, [4, 4, 4, 4]), (10, 4, [4, 3, 3]), (1, 4, [1]),
                                              (128, 4, [4] * 32)])
def test_client_split(c, per, expected):
    assert split_clients(c, per) == expected


def test_argument_parsing():
    assert parse_engines("mongo,postgres") == ["mongo", "postgres"]
    assert parse_ints("16, 64 128") == [16, 64, 128]
    assert parse_cache_modes("warm,cold") == ["warm", "cold"]
    for bad in (lambda: parse_engines("oracle"), lambda: parse_ints("0"), lambda: parse_cache_modes("hot")):
        with pytest.raises(ValueError):
            bad()
    with pytest.raises(ValueError):
        RunConfig(duration_s=2).validate()


class FakeTelemetry:
    def __init__(self, n: int) -> None:
        self.rows = [{"cpu_cores": 1.0 + (i % 2), "mem_rss_bytes": 10 + i, "cache_requests": 100,
                      "cache_misses": 1, "cache_hit_ratio": 0.99} for i in range(n)]

    def timeline(self, t_start, n):
        return self.rows[:n]

    def sources(self):
        return {"engine": {"samples": len(self.rows), "error": None}}


def _measured_run(model, workload: str, warmup_s: int, duration_s: int, clients: int = 2) -> list[dict]:
    store = MemoryStore(model, initial_stock=10_000)
    t_start = time.monotonic_ns() + 50_000_000
    t_measure = t_start + warmup_s * 1_000_000_000
    t_end = t_measure + duration_s * 1_000_000_000
    out = []
    for gid in range(clients):   # sequential, same window: one "process" per client
        rec = Recorder()
        client = Client(store, Sampler(model, 1, gid), WORKLOADS[workload],
                        order_ids=IdBlock(store.n_orders, gid, clients), ledger_ids=IdBlock(10**9, gid, clients),
                        max_attempts=5, rng_seed=gid)
        client.run(rec, t_start, t_measure, t_end, lambda: False)
        out.append({"recorder": rec, "threads": 1, "stuck_threads": 0, "failures": [], "cpu_cores": 1.2,
                    "cpu_user_cores": 0.4})
    return out


def _runner(cfg: RunConfig) -> Runner:
    r = Runner.__new__(Runner)
    r.cfg, r.cancelled, r.docker_error = cfg, False, "no Docker in unit tests"
    return r


def test_result_assembly_and_index(model, tmp_path):
    cfg = RunConfig(warmup_s=0, duration_s=1)
    # Two clients run one after the other inside their own copies of the same 1 s window.
    results = _measured_run(model, "W1", 0, 1, clients=1) + _measured_run(model, "W1", 0, 1, clients=1)
    runner = _runner(cfg)
    result = {"cell": {"engine": "postgres", "workload": "W1", "concurrency": 2, "cache_mode": "warm",
                       "repetition": 1, "profile": "baseline"},
              "config": {"warmup_s": 0, "duration_s": 1}, "status": "ok"}
    cell = Cell("postgres", "W1", 2, "warm")
    runner._assemble(result, cell, results, {"valid": True}, FakeTelemetry(1), 0, 0, time.time(), 0.2)

    s = result["summary"]
    merged = Recorder()
    for r in results:
        merged.merge(r["recorder"])
    assert s["ops"] == sum(st.ok for st in merged.measure.ops.values()) > 0
    assert s["throughput_ops_s"] == s["ops"] / 1
    assert s["errors"] == 0 and s["error_rate"] == 0
    assert s["read_share"] == pytest.approx(0.95, abs=0.03)
    assert Histogram.from_dict(s["histogram"]).count == s["ops"]
    assert sum(op["ops"] for op in result["operations"].values()) == s["ops"]
    assert len(result["timeline"]) == 1 and result["timeline"][0]["ops"] == s["ops"]
    assert result["timeline"][0]["cpu_cores"] == 1.0
    assert result["telemetry"]["summary"]["cache_hit_ratio"] == pytest.approx(0.99)
    assert result["valid"], result["invalid_reasons"]
    assert any("no container telemetry" in w for w in result["warnings"])

    result["matrix_id"] = "matrix-test"
    path = write_result(tmp_path, "bench", "bench-test-1", result)
    json.loads(path.read_text(encoding="utf-8"))              # serialisable
    result.update(run_id="bench-test-1", kind="bench")
    index_result(tmp_path, result, path)
    index_result(tmp_path, result, path)                       # idempotent
    with sqlite3.connect(tmp_path / "index.sqlite") as conn:
        row = conn.execute("SELECT engine, workload, ops, valid, p99_ms, cache_hit_ratio FROM runs").fetchall()
        ops = conn.execute("SELECT count(*) FROM run_ops").fetchone()[0]
    assert row == [("postgres", "W1", s["ops"], 1, s["latency_ms"]["p99"], pytest.approx(0.99))]
    assert ops == len(result["operations"])
    assert rebuild(tmp_path) == 1


def test_validity_rules(model):
    cfg = RunConfig(warmup_s=0, duration_s=1)
    runner = _runner(cfg)
    results = _measured_run(model, "W1", 0, 1, clients=1)
    results[0]["cpu_user_cores"] = 0.97
    result = {"cell": {}, "config": {}, "status": "ok",
              "cold_restart": {"page_cache": {"dropped": False, "error": "not privileged"}}}
    runner._assemble(result, Cell("mysql", "W1", 1, "cold"), results, {"valid": False, "stalled_s": 3.2},
                     FakeTelemetry(1), 0, 0, time.time(), 0.1)
    reasons = " | ".join(result["invalid_reasons"])
    assert not result["valid"]
    assert "client-bound" in reasons and "host stalled" in reasons and "page-cache drop" in reasons


def test_contention_failures_warn_but_do_not_invalidate(model):
    runner = _runner(RunConfig(warmup_s=0, duration_s=1))
    results = _measured_run(model, "W1", 0, 1, clients=1)
    m = results[0]["recorder"].measure
    ok = sum(s.ok for s in m.ops.values())
    m.op("product_view").errors += ok // 10
    m.errors["write_conflict"] += ok // 10
    result = {"cell": {}, "config": {}, "status": "ok"}
    runner._assemble(result, Cell("mongo", "W1", 1, "warm"), results, {"valid": True}, FakeTelemetry(1), 0, 0,
                     time.time(), 0.1)
    s = result["summary"]
    assert s["error_rate"] > 0.05 and s["contention_failure_rate"] == s["error_rate"] and s["other_error_rate"] == 0
    assert result["valid"], result["invalid_reasons"]
    assert any("still conflicted" in w for w in result["warnings"])
    m.op("product_view").errors += ok // 10
    m.errors["connection"] += ok // 10
    runner._assemble(result, Cell("mongo", "W1", 1, "warm"), results, {"valid": True}, FakeTelemetry(1), 0, 0,
                     time.time(), 0.1)
    assert not result["valid"] and "connection" in " ".join(result["invalid_reasons"])


def test_telemetry_summary_hit_ratio_is_weighted():
    rows = [{"cache_requests": 1000, "cache_misses": 0, "cpu_cores": 1.0},
            {"cache_requests": 10, "cache_misses": 10, "cpu_cores": 2.0}, {}]
    s = _telemetry_summary(rows)
    assert s["cache_hit_ratio"] == pytest.approx(1 - 10 / 1010)
    assert s["cpu_cores_mean"] == 1.5 and s["cpu_cores_max"] == 2.0 and s["seconds"] == 3
