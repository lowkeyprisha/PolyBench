"""`datagen seed`: reset -> bulk load -> finalize -> verify, one engine at a time.

Engines are loaded sequentially, never concurrently: they share the host's disks
and CPUs, and a concurrent load would make each engine's ingestion throughput
depend on the others. The plan is built once and shared by every engine.

The schema steps run the same infra/scripts/schema.sh that `make schema` uses, so
DDL is applied by each engine's own CLI exactly as in Phase 1. Each engine's run
writes results/ingest/<run_id>.json, including failed runs.
"""

from __future__ import annotations

import logging
import math
import os
import shutil
import subprocess
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from polybench_common.clients import server_version
from polybench_common.domain import SCHEMA_VERSION
from polybench_common.envinfo import cpu_count, environment_info
from polybench_common.meta import STATE_LOADED, STATE_LOADING, STATE_PRE_LOAD, read_meta, write_meta
from polybench_common.results import iso_utc, new_run_id, utc_now, write_result
from polybench_common.settings import Settings
from polybench_common.stalls import StallMonitor

from . import __version__
from .chunks import PHASES, chunk_counts
from .loaders import make_loader
from .pipeline import Pipeline, PhaseStats
from .plan import Layout, Plan, build_plan
from .spec import DatasetSpec
from .tables import fold_checks
from .verify import compare, verify_engine
from .worker import make_pool, pool_scan_map

log = logging.getLogger("datagen.seed")

DEFAULT_BATCH_ROWS = 50_000


class SeedError(RuntimeError):
    pass


def default_workers(streams: int) -> int:
    """Leave room for the database (DB_CPUS) and the load streams on the client host."""
    return max(2, min(8, cpu_count() - 2 - streams))


@dataclass(frozen=True)
class SeedOptions:
    profile: str
    streams: int = 2
    workers: int = 0          # 0 = default_workers(streams)
    prefetch: int = 0         # 0 = ceil(workers / streams) + 1
    batch_rows: int = DEFAULT_BATCH_ROWS
    manage_schema: bool = True
    verify: bool = True
    deep: bool = False

    def resolved(self) -> SeedOptions:
        workers = self.workers or default_workers(self.streams)
        prefetch = self.prefetch or math.ceil(workers / self.streams) + 1
        return SeedOptions(self.profile, self.streams, workers, prefetch, self.batch_rows,
                           self.manage_schema, self.verify, self.deep)


def run_schema(settings: Settings, action: str, engine: str, profile: str | None = None) -> float:
    script = settings.repo_root / "infra" / "scripts" / "schema.sh"
    cmd = ["sh", str(script), action] + ([profile] if profile else [])
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, env={**os.environ, "ENGINES": engine}, check=False)
    if proc.returncode != 0:
        raise SeedError(f"{engine}: 'schema.sh {action}{' ' + profile if profile else ''}' "
                        f"failed with exit code {proc.returncode}")
    return time.perf_counter() - t0


@contextmanager
def plan_workspace(spec: DatasetSpec, layout: Layout, workers: int) -> Iterator[tuple[Plan, str, Any]]:
    """Builds the plan with a worker pool, saves it for memory-mapping, yields (plan, dir, pool)."""
    directory = Path(tempfile.mkdtemp(prefix="polybench-plan-"))
    pool = make_pool(workers)
    try:
        log.info("planning %s with %d worker processes ...", spec.label, workers)
        plan = build_plan(spec, layout, parallelism=workers, scan_map=pool_scan_map(pool))
        plan.save(directory)
        rows = {t: v["rows"] for t, v in plan.manifest["tables"].items()}
        log.info("plan ready in %.2fs: %s (fingerprint %s)", sum(plan.timings.values()),
                 ", ".join(f"{t}={n:,}" for t, n in rows.items()), plan.fingerprint[:16])
        yield plan, str(directory), pool
    finally:
        pool.shutdown(wait=True, cancel_futures=True)
        shutil.rmtree(directory, ignore_errors=True)


def dataset_meta(plan: Plan) -> dict[str, str]:
    import json

    return {
        "dataset_version": plan.spec.version,
        "dataset_scale": plan.spec.scale,
        "dataset_seed": str(plan.spec.seed),
        "dataset_fingerprint": plan.fingerprint,
        "dataset_rows": json.dumps({t: v["rows"] for t, v in plan.manifest["tables"].items()}, sort_keys=True),
    }


def preflight(engine: str, settings: Settings, opts: SeedOptions) -> dict[str, str]:
    meta = read_meta(engine, settings)
    if not meta:
        raise SeedError(f"{engine}: no PolyBench schema; run 'make schema PROFILE={opts.profile}' or omit --no-schema")
    if meta.get("schema_version") != SCHEMA_VERSION:
        raise SeedError(f"{engine}: schema_version {meta.get('schema_version')} != {SCHEMA_VERSION}")
    if opts.manage_schema and meta.get("profile") != opts.profile:
        raise SeedError(f"{engine}: profile is {meta.get('profile')} after reset to {opts.profile}")
    if meta.get("schema_state") != STATE_PRE_LOAD:
        raise SeedError(f"{engine}: schema_state is '{meta.get('schema_state')}', expected '{STATE_PRE_LOAD}' "
                        "(reset the schema before loading)")
    nonempty = make_loader(engine, settings).nonempty_tables()
    if nonempty:
        raise SeedError(f"{engine}: tables already hold rows: {', '.join(nonempty)}")
    return meta


def load_phases(engine: str, settings: Settings, plan: Plan, plan_dir: str, pool: Any,
                opts: SeedOptions) -> list[PhaseStats]:
    loader = make_loader(engine, settings)
    pipeline = Pipeline(pool, plan_dir, loader.fmt, opts.streams, opts.prefetch)
    counts = chunk_counts(plan)
    results = []
    for phase in PHASES:
        stats = pipeline.run_phase(phase, counts[phase], loader.open_stream)
        s = stats.summary()
        log.info("%s %-16s %12s rows in %8.2fs  %12s rows/s  %8.1f MB/s%s", engine, phase, f"{s['rows']:,}",
                 s["wall_s"], f"{s['rows_per_s']:,.0f}", s["mb_per_s"],
                 "  (client-bound)" if s["client_bound"] else "")
        results.append(stats)
    return results


def self_check(plan: Plan, phases: list[PhaseStats]) -> None:
    """What the streams sent must equal the plan manifest exactly (generator determinism guard)."""
    sent: dict[str, dict[str, int]] = {}
    for stats in phases:
        for table, agg in stats.checks.items():
            fold_checks(sent.setdefault(table, {}), agg)
    problems = compare(plan.manifest["tables"], sent)
    if problems:
        raise SeedError("generated rows differ from the plan manifest: " + "; ".join(problems[:10]))


def totals(phases: list[PhaseStats]) -> dict[str, Any]:
    """Whole-load throughput over the timed phase windows (connections and prefetch fill excluded)."""
    rows = sum(p.rows for p in phases)
    logical = sum(p.logical_rows for p in phases)
    nbytes = sum(p.nbytes for p in phases)
    wall = max(sum(p.wall_s for p in phases), 1e-9)
    return {
        "rows": rows, "logical_rows": logical, "bytes": nbytes, "phase_wall_s": round(wall, 4),
        "rows_per_s": round(rows / wall, 1), "logical_rows_per_s": round(logical / wall, 1),
        "mb_per_s": round(nbytes / wall / 1e6, 3),
        "client_bound_phases": [p.phase for p in phases if p.summary()["client_bound"]],
        "invalid_phases": [p.phase for p in phases if not p.host.get("valid", True)],
    }


def seed_engine(engine: str, settings: Settings, plan: Plan, plan_dir: str, pool: Any,
                opts: SeedOptions) -> Path:
    run_id = new_run_id("ingest")
    started = utc_now()
    timings: dict[str, float] = {"plan_s": round(sum(plan.timings.values()), 3)}
    phases: list[PhaseStats] = []
    report: dict[str, Any] = {}
    status, error, version, meta_after = "failed", None, None, {}
    profile = opts.profile if opts.manage_schema else None  # with --no-schema, read from the engine
    host: dict[str, Any] = {}
    log.info("===== %s: seeding %s, %s (run %s) =====", engine, plan.spec.label,
             f"profile={opts.profile}" if opts.manage_schema else "existing schema", run_id)
    try:
        if opts.manage_schema:
            timings["reset_s"] = round(run_schema(settings, "reset", engine, opts.profile), 3)
        profile = preflight(engine, settings, opts)["profile"]
        version = server_version(engine, settings)
        write_meta(engine, settings, {**dataset_meta(plan), "schema_state": STATE_LOADING, "ingest_run_id": run_id})

        t0 = time.perf_counter()
        phases = load_phases(engine, settings, plan, plan_dir, pool, opts)
        timings["load_s"] = round(time.perf_counter() - t0, 3)
        self_check(plan, phases)
        write_meta(engine, settings, {"schema_state": STATE_LOADED, "loaded_at": iso_utc(utc_now())})

        if opts.manage_schema:
            log.info("%s: finalize (secondary indexes, statistics, flush) ...", engine)
            with StallMonitor() as finalize_monitor:
                timings["finalize_s"] = round(run_schema(settings, "finalize", engine), 3)
            host["finalize"] = finalize_monitor.report()
            timings["time_to_ready_s"] = round(timings["reset_s"] + timings["load_s"] + timings["finalize_s"], 3)
        if opts.verify:
            log.info("%s: verifying against the manifest%s ...", engine, " (deep)" if opts.deep else "")
            report = verify_engine(engine, settings, plan.manifest, deep=opts.deep)
            timings["verify_s"] = report["duration_s"]
            if not report["ok"]:
                raise SeedError(f"{engine}: verification failed: " + "; ".join(report["problems"][:10]))
        meta_after = read_meta(engine, settings)
        status = "ok"
    except BaseException as exc:
        error = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        phase_totals = totals(phases)
        measurement_valid = not phase_totals["invalid_phases"] and all(h["valid"] for h in host.values())
        if not measurement_valid:
            log.warning("%s: host stalls detected; this run's timings are marked invalid", engine)
        payload = {
            "status": status,
            "error": error,
            "engine": engine,
            "server_version": version,
            "profile": profile,
            "method": make_loader(engine, settings).method,
            "generator_version": __version__,
            "dataset": {**plan.spec.to_dict(), "fingerprint": plan.fingerprint,
                        "rows": {t: v["rows"] for t, v in plan.manifest["tables"].items()}},
            "config": {**asdict(opts), "layout": asdict(plan.layout)},
            "environment": environment_info(settings),
            "started_at": iso_utc(started),
            "finished_at": iso_utc(utc_now()),
            "timings_s": timings,
            "measurement_valid": measurement_valid,
            "totals": phase_totals,
            "host_stalls": host or None,
            "phases": [{**p.summary(), "chunk_records": p.chunk_table()} for p in phases],
            "verify": report or None,
            "meta": meta_after or None,
        }
        path = write_result(settings.results_dir, "ingest", run_id, payload)
        log.info("%s: result %s -> %s", engine, status, path)
    return path


def seed(settings: Settings, spec: DatasetSpec, engines: list[str], opts: SeedOptions) -> list[Path]:
    opts = opts.resolved()
    layout = Layout.from_batch_rows(opts.batch_rows)
    paths = []
    with plan_workspace(spec, layout, opts.workers) as (plan, plan_dir, pool):
        for engine in engines:
            paths.append(seed_engine(engine, settings, plan, plan_dir, pool, opts))
    return paths
