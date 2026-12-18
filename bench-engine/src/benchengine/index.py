"""SQLite index over results/bench/*.json, for fast filtering (API, dashboard, reports).

The JSON files are the source of truth; the index holds one row per run (the
headline numbers) and one per (run, operation), and can always be rebuilt from the
files with `benchengine index --rebuild`.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from polybench_common.results import adopt_owner

INDEX_NAME = "index.sqlite"
INDEX_VERSION = 1

_SCHEMA = """
CREATE TABLE IF NOT EXISTS index_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    matrix_id TEXT,
    started_at TEXT, finished_at TEXT,
    status TEXT NOT NULL, valid INTEGER NOT NULL,
    engine TEXT NOT NULL, workload TEXT NOT NULL, profile TEXT, concurrency INTEGER NOT NULL,
    cache_mode TEXT NOT NULL, repetition INTEGER,
    dataset_scale TEXT, dataset_seed TEXT, server_version TEXT,
    warmup_s REAL, duration_s REAL,
    ops INTEGER, throughput_ops_s REAL, throughput_ci95 REAL,
    errors INTEGER, error_rate REAL, aborted INTEGER, retries INTEGER, deadlocks INTEGER, write_conflicts INTEGER,
    p50_ms REAL, p90_ms REAL, p95_ms REAL, p99_ms REAL, p999_ms REAL, max_ms REAL, mean_ms REAL,
    cpu_cores_mean REAL, mem_rss_max_bytes REAL, cache_hit_ratio REAL, read_iops_mean REAL, write_iops_mean REAL,
    invalid_reasons TEXT,
    path TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS runs_cell ON runs (workload, engine, profile, concurrency, cache_mode);
CREATE TABLE IF NOT EXISTS run_ops (
    run_id TEXT NOT NULL REFERENCES runs (run_id) ON DELETE CASCADE,
    operation TEXT NOT NULL,
    kind TEXT, ops INTEGER, errors INTEGER, aborted INTEGER, not_found INTEGER, throughput_ops_s REAL,
    p50_ms REAL, p90_ms REAL, p95_ms REAL, p99_ms REAL, p999_ms REAL, max_ms REAL, mean_ms REAL,
    PRIMARY KEY (run_id, operation)
);
"""

_RUN_COLUMNS = (
    "run_id", "matrix_id", "started_at", "finished_at", "status", "valid", "engine", "workload", "profile",
    "concurrency", "cache_mode", "repetition", "dataset_scale", "dataset_seed", "server_version", "warmup_s",
    "duration_s", "ops", "throughput_ops_s", "throughput_ci95", "errors", "error_rate", "aborted", "retries",
    "deadlocks", "write_conflicts", "p50_ms", "p90_ms", "p95_ms", "p99_ms", "p999_ms", "max_ms", "mean_ms",
    "cpu_cores_mean", "mem_rss_max_bytes", "cache_hit_ratio", "read_iops_mean", "write_iops_mean",
    "invalid_reasons", "path",
)
_OP_COLUMNS = ("run_id", "operation", "kind", "ops", "errors", "aborted", "not_found", "throughput_ops_s",
               "p50_ms", "p90_ms", "p95_ms", "p99_ms", "p999_ms", "max_ms", "mean_ms")


def connect(results_dir: Path) -> sqlite3.Connection:
    results_dir.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(results_dir / INDEX_NAME, timeout=30)
    conn.execute("PRAGMA journal_mode = DELETE")
    conn.execute("PRAGMA foreign_keys = ON")
    conn.executescript(_SCHEMA)
    conn.execute("INSERT OR REPLACE INTO index_meta (key, value) VALUES ('version', ?)", (str(INDEX_VERSION),))
    conn.commit()
    adopt_owner([results_dir / INDEX_NAME], results_dir)
    return conn


def run_row(result: dict[str, Any], path: str) -> tuple[tuple, list[tuple]]:
    cell = result.get("cell", {})
    summary = result.get("summary") or {}
    lat = summary.get("latency_ms") or {}
    tel = (result.get("telemetry") or {}).get("summary") or {}
    events = summary.get("error_events") or {}
    dataset = result.get("dataset") or {}
    row = {
        "run_id": result["run_id"], "matrix_id": result.get("matrix_id"),
        "started_at": result.get("started_at"), "finished_at": result.get("finished_at"),
        "status": result.get("status", "unknown"), "valid": 1 if result.get("valid") else 0,
        "engine": cell.get("engine"), "workload": cell.get("workload"), "profile": cell.get("profile"),
        "concurrency": cell.get("concurrency"), "cache_mode": cell.get("cache_mode"),
        "repetition": cell.get("repetition"),
        "dataset_scale": dataset.get("scale"), "dataset_seed": dataset.get("seed"),
        "server_version": (result.get("engine") or {}).get("server_version"),
        "warmup_s": (result.get("config") or {}).get("warmup_s"),
        "duration_s": (result.get("config") or {}).get("duration_s"),
        "ops": summary.get("ops"), "throughput_ops_s": summary.get("throughput_ops_s"),
        "throughput_ci95": ((summary.get("batch_means") or {}).get("throughput_ops_s") or {}).get("ci95"),
        "errors": summary.get("errors"), "error_rate": summary.get("error_rate"),
        "aborted": summary.get("aborted"), "retries": summary.get("retries"),
        "deadlocks": events.get("deadlock", 0), "write_conflicts": events.get("write_conflict", 0),
        **{f"{k}_ms": lat.get(k) for k in ("p50", "p90", "p95", "p99", "p999", "max", "mean")},
        "cpu_cores_mean": tel.get("cpu_cores_mean"), "mem_rss_max_bytes": tel.get("mem_rss_bytes_max"),
        "cache_hit_ratio": tel.get("cache_hit_ratio"), "read_iops_mean": tel.get("read_iops_mean"),
        "write_iops_mean": tel.get("write_iops_mean"),
        "invalid_reasons": json.dumps(result.get("invalid_reasons") or []),
        "path": path,
    }
    ops = []
    for name, op in (result.get("operations") or {}).items():
        lat_op = op.get("latency_ms") or {}
        ops.append((result["run_id"], name, op.get("kind"), op.get("ops"), op.get("errors"), op.get("aborted"),
                    op.get("not_found"), op.get("throughput_ops_s"),
                    *(lat_op.get(k) for k in ("p50", "p90", "p95", "p99", "p999", "max", "mean"))))
    return tuple(row[c] for c in _RUN_COLUMNS), ops


def upsert(conn: sqlite3.Connection, result: dict[str, Any], path: str) -> None:
    row, ops = run_row(result, path)
    with conn:
        conn.execute("DELETE FROM runs WHERE run_id = ?", (result["run_id"],))
        conn.execute(f"INSERT INTO runs ({', '.join(_RUN_COLUMNS)}) VALUES ({', '.join('?' * len(_RUN_COLUMNS))})",
                     row)
        conn.executemany(f"INSERT INTO run_ops ({', '.join(_OP_COLUMNS)}) VALUES ({', '.join('?' * len(_OP_COLUMNS))})",
                         ops)


def index_result(results_dir: Path, result: dict[str, Any], path: Path) -> None:
    conn = connect(results_dir)
    try:
        upsert(conn, result, path.relative_to(results_dir).as_posix())
    finally:
        conn.close()


def rebuild(results_dir: Path) -> int:
    files: Iterable[Path] = sorted((results_dir / "bench").glob("*.json"))
    conn = connect(results_dir)
    n = 0
    try:
        with conn:
            conn.execute("DELETE FROM run_ops")
            conn.execute("DELETE FROM runs")
        for f in files:
            try:
                result = json.loads(f.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            if result.get("kind") != "bench" or "cell" not in result:
                continue
            upsert(conn, result, f.relative_to(results_dir).as_posix())
            n += 1
    finally:
        conn.close()
    return n
