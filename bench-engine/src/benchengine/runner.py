"""Runs benchmark cells and assembles their results.

A cell is (engine, workload, concurrency, cache mode, repetition); the physical
profile is whatever the engine holds (recorded from polybench_meta). One run:

  1. preflight     schema ready, dataset known, expected profile; derive the key model
  2. prepare       id bases above existing rows; W5: stock top-up; server settings
  3. cache state   cold: stop engine, drop kernel page cache, start, wait ready
                   warm: the warmup phase below runs first
  4. clients       ceil(concurrency / threads_per_process) worker processes connect
                   all `concurrency` clients before the clock starts
  5. phases        [t_start, t_measure) warmup (skipped when cold), [t_measure, t_end)
                   measurement; telemetry samples every second throughout; a host-
                   stall monitor watches the measurement window
  6. plans         EXPLAIN of the workload's statements (after measuring)
  7. result        results/bench/<run_id>.json + the SQLite index

Matrix order interleaves engines inside each (workload, concurrency, cache) group
and rotates which engine goes first, so slow drift of the host (thermal state,
background load) does not always favour the same engine.
"""

from __future__ import annotations

import logging
import math
import multiprocessing as mp
import queue as queue_mod
import time
import traceback
from dataclasses import asdict, dataclass, field
from typing import Any

from polybench_common.clients import server_version
from polybench_common.domain import ENGINES
from polybench_common.envinfo import environment_info
from polybench_common.results import iso_utc, new_run_id, utc_now, write_result
from polybench_common.settings import Settings
from polybench_common.stalls import StallMonitor

from . import __version__
from .access import ACCESS_VERSION, AccessModel, now_ms
from .client import Recorder
from .dockerctl import Docker, DockerUnavailable
from .histogram import Histogram
from .index import index_result
from .live import LiveStatus
from .prepare import engine_settings, max_ids, preflight, top_up_stock, wait_ready
from .stores.base import RETRYABLE
from .stats import batch_means, steady_state
from .telemetry import Telemetry
from .worker import SHARED_CANCEL, SHARED_T_END, SHARED_T_MEASURE, SHARED_T_START, WorkerArgs, process_main
from .workloads import OPERATIONS, READ, WORKLOADS

log = logging.getLogger("benchengine.runner")

CACHE_MODES = ("warm", "cold")
READY_TIMEOUT_S = 180.0
START_LEAD_S = 1.0
RESULT_GRACE_S = 30.0
CLIENT_BOUND_CORES = 0.90        # user CPU of one worker process: its interpreter lock is saturated
MAX_ERROR_RATE = 0.01            # failures other than contention: connection, timeout, constraint, other
MAX_WARM_DRIFT = 0.20
DATASET_LOOKUPS = ("product_view", "user_view", "order_view")


@dataclass(frozen=True)
class RunConfig:
    warmup_s: int = 30
    duration_s: int = 60
    threads_per_process: int = 4
    seed: int = 1
    op_timeout_s: float = 30.0
    max_attempts: int = 5
    plans: bool = True
    drop_page_cache: bool = True
    require_docker: bool = True
    cooldown_s: float = 5.0
    expect_profile: str | None = None

    def validate(self) -> None:
        if self.duration_s < 4:
            raise ValueError("duration must be at least 4 seconds")
        if self.warmup_s < 0 or self.threads_per_process < 1 or self.max_attempts < 1 or self.op_timeout_s <= 0:
            raise ValueError("invalid run configuration")


@dataclass(frozen=True)
class Cell:
    engine: str
    workload: str
    concurrency: int
    cache_mode: str
    repetition: int = 1


def plan_matrix(engines: list[str], workloads: list[str], concurrencies: list[int], cache_modes: list[str],
                repetitions: int) -> list[Cell]:
    cells, group = [], 0
    for rep in range(1, repetitions + 1):
        for w in workloads:
            for c in concurrencies:
                for mode in cache_modes:
                    k = group % len(engines)
                    for e in engines[k:] + engines[:k]:
                        cells.append(Cell(e, w, c, mode, rep))
                    group += 1
    return cells


def split_clients(concurrency: int, per_process: int) -> list[int]:
    procs = math.ceil(concurrency / per_process)
    base, extra = divmod(concurrency, procs)
    return [base + (1 if i < extra else 0) for i in range(procs)]


@dataclass
class _Workers:
    procs: list[Any] = field(default_factory=list)
    queue: Any = None
    go: Any = None
    shared: Any = None
    counters: Any = None

    def terminate(self) -> None:
        for p in self.procs:
            if p.is_alive():
                p.terminate()
        for p in self.procs:
            p.join(timeout=5)


class Runner:
    def __init__(self, settings: Settings, cfg: RunConfig, live: LiveStatus, matrix_id: str) -> None:
        cfg.validate()
        self.settings = settings
        self.cfg = cfg
        self.live = live
        self.matrix_id = matrix_id
        self.cache_root = settings.results_dir / ".cache"
        self.docker: Docker | None = None
        self.docker_error: str | None = None
        try:
            self.docker = Docker.connect()
        except DockerUnavailable as exc:
            self.docker_error = str(exc)
            if cfg.require_docker:
                raise
            log.warning("%s: container telemetry and cold-cache runs are unavailable", exc)
        self.environment = environment_info(settings)
        if self.docker is not None:
            try:
                self.environment["docker"] = self.docker.version()
            except Exception as exc:  # informational only
                self.environment["docker"] = {"error": str(exc)}
        self.cancelled = False

    # ---- one cell -------------------------------------------------------------------------
    def run_cell(self, cell: Cell, position: int) -> dict[str, Any]:
        cfg = self.cfg
        workload = WORKLOADS[cell.workload]
        run_id = new_run_id("bench")
        started = utc_now()
        warmup_s = 0 if cell.cache_mode == "cold" else cfg.warmup_s
        result: dict[str, Any] = {
            "matrix_id": self.matrix_id,
            "started_at": iso_utc(started),
            "status": "running",
            "cell": {**asdict(cell), "profile": None},
            "config": {**asdict(cfg), "warmup_s": warmup_s, "warmup_s_requested": cfg.warmup_s,
                       "harness_version": __version__, "access_model_version": ACCESS_VERSION},
            "workload": workload.describe(),
        }
        workers = _Workers()
        telemetry: Telemetry | None = None
        try:
            self._progress(position, cell, run_id, phase="preparing")
            meta, spec = preflight(cell.engine, self.settings, cfg.expect_profile)
            result["cell"]["profile"] = meta.get("profile")
            result["schema"] = {k: v for k, v in meta.items() if not k.startswith("dataset_")}
            result["dataset"] = {"version": spec.version, "scale": spec.scale, "seed": spec.seed,
                                 "fingerprint": meta.get("dataset_fingerprint"),
                                 "rows": _json(meta.get("dataset_rows")),
                                 "users": spec.users, "products": spec.products, "orders": spec.orders}
            access_dir = AccessModel.prepare(spec, self.cache_root)
            container = self.docker.container(cell.engine) if self.docker else None
            engine_info: dict[str, Any] = {"server_version": server_version(cell.engine, self.settings),
                                           "settings": engine_settings(cell.engine, self.settings)}

            ids = max_ids(cell.engine, self.settings)
            ledger_rows = (result["dataset"]["rows"] or {}).get("inventory_ledger")
            result["drift"] = {"orders_added": ids["order_id"] - spec.orders,
                               "ledger_rows_added": (ids["ledger_id"] - ledger_rows) if ledger_rows else None}
            if workload.sells_stock:
                result["stock_top_up"] = top_up_stock(cell.engine, self.settings, ids["ledger_id"], now_ms())
                ids = max_ids(cell.engine, self.settings)
            result["id_bases"] = ids

            if cell.cache_mode == "cold":
                if container is None:
                    raise DockerUnavailable(f"cold-cache runs need the Docker daemon ({self.docker_error})")
                self._progress(position, cell, run_id, phase="cold restart")
                cold = self.docker.cold_restart(container, cfg.drop_page_cache)
                cold["engine_ready_s"] = round(wait_ready(cell.engine, self.settings), 3)
                result["cold_restart"] = cold
            if container is not None:
                engine_info["container"] = Docker.limits(container)
            result["engine"] = engine_info

            telemetry = Telemetry(cell.engine, self.settings, container)
            telemetry.start()
            self._progress(position, cell, run_id, phase="connecting")
            sizes = split_clients(cell.concurrency, cfg.threads_per_process)
            self._spawn(workers, cell, run_id, sizes, spec.to_dict(), str(access_dir), ids)
            connect_s = self._await_ready(workers, len(sizes))

            t_start = time.monotonic_ns() + int(START_LEAD_S * 1e9)
            t_measure = t_start + warmup_s * 1_000_000_000
            t_end = t_measure + cfg.duration_s * 1_000_000_000
            workers.shared[SHARED_T_START] = t_start
            workers.shared[SHARED_T_MEASURE] = t_measure
            workers.shared[SHARED_T_END] = t_end
            wall_start = time.time() + START_LEAD_S
            workers.go.set()
            results, stalls = self._supervise(workers, cell, run_id, position, t_start, t_measure, t_end, telemetry)
            telemetry.stop()

            plans = []
            if cfg.plans and not self.cancelled:
                self._progress(position, cell, run_id, phase="capturing plans")
                from .explain import capture

                plans = capture(cell.engine, self.settings, workload, AccessModel.load(spec, access_dir))
            self._assemble(result, cell, results, stalls, telemetry, t_start, warmup_s, wall_start, connect_s)
            result["plans"] = plans
            result["status"] = "cancelled" if self.cancelled else "ok"
        except Exception as exc:
            log.error("%s %s c=%d %s failed: %s", cell.engine, cell.workload, cell.concurrency, cell.cache_mode, exc)
            result["status"] = "cancelled" if self.cancelled else "failed"
            result["error"] = f"{type(exc).__name__}: {exc}"
            result["traceback"] = traceback.format_exc()[-4000:]
        finally:
            workers.terminate()
            if telemetry is not None:
                telemetry.stop()
        if result["status"] != "ok":
            result["valid"] = False
            result.setdefault("invalid_reasons", []).append(f"run {result['status']}")
        result["finished_at"] = iso_utc(utc_now())
        result["environment"] = self.environment
        path = write_result(self.settings.results_dir, "bench", run_id, result)
        result["run_id"], result["kind"] = run_id, "bench"
        try:
            index_result(self.settings.results_dir, result, path)
        except Exception as exc:  # the JSON file is the source of truth; `index --rebuild` recovers
            log.warning("could not update the SQLite index: %s", exc)
        result["path"] = str(path)
        return result

    # ---- processes ----------------------------------------------------------------------------
    def _spawn(self, w: _Workers, cell: Cell, run_id: str, sizes: list[int], spec: dict, access_dir: str,
               ids: dict[str, int]) -> None:
        ctx = mp.get_context("spawn")
        w.queue = ctx.Queue()
        w.go = ctx.Event()
        w.shared = ctx.RawArray("q", 4)
        w.counters = ctx.RawArray("q", 2 * cell.concurrency)
        first = 0
        for i, n in enumerate(sizes):
            args = WorkerArgs(index=i, engine=cell.engine, workload=cell.workload, threads=n, first_client=first,
                              total_clients=cell.concurrency, run_seed=self.cfg.seed,
                              op_timeout_s=self.cfg.op_timeout_s, max_attempts=self.cfg.max_attempts,
                              order_id_base=ids["order_id"],
                              ledger_id_base=ids["ledger_id"], access_dir=access_dir, spec=spec, run_id=run_id)
            p = ctx.Process(target=process_main, args=(args, w.queue, w.go, w.shared, w.counters),
                            name=f"bench-worker-{i}", daemon=True)
            p.start()
            w.procs.append(p)
            first += n

    def _await_ready(self, w: _Workers, n: int) -> float:
        t0 = time.monotonic()
        ready = 0
        while ready < n:
            remaining = READY_TIMEOUT_S - (time.monotonic() - t0)
            if remaining <= 0:
                raise RuntimeError(f"only {ready}/{n} worker processes connected within {READY_TIMEOUT_S:.0f}s")
            try:
                msg = w.queue.get(timeout=min(1.0, remaining))
            except queue_mod.Empty:
                dead = [p.name for p in w.procs if p.exitcode is not None]
                if dead:
                    raise RuntimeError(f"worker processes exited during connect: {', '.join(dead)}") from None
                if self.live.cancel_requested():
                    self.cancelled = True
                    raise RuntimeError("cancelled while connecting") from None
                continue
            if msg[0] == "error":
                raise RuntimeError(f"worker {msg[1]} failed to start: {msg[2]}")
            if msg[0] == "ready":
                ready += 1
        return round(time.monotonic() - t0, 3)

    def _supervise(self, w: _Workers, cell: Cell, run_id: str, position: int, t_start: int, t_measure: int,
                   t_end: int, telemetry: Telemetry) -> tuple[list[dict], dict]:
        n = len(w.procs)
        results: dict[int, dict] = {}
        stall = StallMonitor()
        stall_started = stall_stopped = False
        last_ops, last_t = 0, time.monotonic()
        deadline = t_end + int((self.cfg.op_timeout_s + RESULT_GRACE_S) * 1e9)
        while len(results) < n:
            now = time.monotonic_ns()
            if not stall_started and now >= t_measure:
                stall.start()
                stall_started = True
            if stall_started and not stall_stopped and now >= t_end:
                stall.stop()
                stall_stopped = True
            if now > deadline:
                raise RuntimeError(f"{n - len(results)} worker processes did not report within the grace period")
            try:
                msg = w.queue.get(timeout=1.0)
                if msg[0] == "result":
                    results[msg[1]] = msg[2]
                elif msg[0] == "error":
                    raise RuntimeError(f"worker {msg[1]} failed: {msg[2]}")
            except queue_mod.Empty:
                pass
            if self.live.cancel_requested() and not self.cancelled:
                self.cancelled = True
                w.shared[SHARED_CANCEL] = 1
            missing = [p for i, p in enumerate(w.procs) if i not in results and p.exitcode not in (None, 0)]
            if missing:
                raise RuntimeError(f"worker process {missing[0].name} died (exit code {missing[0].exitcode})")
            ops = sum(w.counters[0::2])
            errors = sum(w.counters[1::2])
            t = time.monotonic()
            elapsed = (time.monotonic_ns() - t_start) / 1e9
            phase = ("starting" if elapsed < 0 else "warmup" if time.monotonic_ns() < t_measure
                     else "measuring" if time.monotonic_ns() < t_end else "draining")
            self._progress(position, cell, run_id, phase=phase, elapsed_s=round(max(0.0, elapsed), 1),
                           total_s=round((t_end - t_start) / 1e9, 1), ops=ops, errors=errors,
                           ops_per_s=round((ops - last_ops) / max(1e-6, t - last_t), 1),
                           telemetry=telemetry.latest())
            last_ops, last_t = ops, t
        if stall_started and not stall_stopped:
            stall.stop()
        return [results[i] for i in sorted(results)], stall.report() if stall_started else {"valid": True}

    def _progress(self, position: int, cell: Cell, run_id: str, **fields: Any) -> None:
        self.live.write(current={"position": position, "run_id": run_id, **asdict(cell), **fields})

    # ---- assembly -----------------------------------------------------------------------------
    def _assemble(self, result: dict[str, Any], cell: Cell, results: list[dict], stalls: dict,
                  telemetry: Telemetry, t_start: int, warmup_s: int, wall_start: float, connect_s: float) -> None:
        cfg = self.cfg
        rec = Recorder()
        for r in results:
            rec.merge(r["recorder"])
        m = rec.measure
        duration = cfg.duration_s
        ok = sum(s.ok for s in m.ops.values())
        errors = sum(s.errors for s in m.ops.values())
        aborted = sum(s.aborted for s in m.ops.values())
        attempted = ok + errors + aborted
        overall = Histogram.merged(s.hist for s in m.ops.values())

        operations = {}
        for name, s in sorted(m.ops.items()):
            op_attempted = s.ok + s.errors + s.aborted
            operations[name] = {
                "kind": OPERATIONS[name].kind,
                "ops": s.ok, "errors": s.errors, "aborted": s.aborted, "not_found": s.not_found,
                "fallbacks": s.fallbacks, "share": (op_attempted / attempted) if attempted else None,
                "rows_mean": (s.rows / s.ok) if s.ok else None,
                "throughput_ops_s": s.ok / duration,
                "latency_ms": s.hist.summary_ms(),
                "histogram": s.hist.to_dict(),
            }
        result["operations"] = operations
        reads = sum(v["ops"] + v["errors"] + v["aborted"] for v in operations.values() if v["kind"] == READ)

        total_s = warmup_s + duration
        measure_range = range(warmup_s, total_s)
        per_second_ops = [rec.seconds[s].ok if s in rec.seconds else 0 for s in measure_range]
        per_second_hist = [rec.seconds[s].hist if s in rec.seconds else None for s in measure_range]
        events = dict(m.events)
        result["summary"] = {
            "ops": ok, "errors": errors, "aborted": aborted, "attempted": attempted,
            "throughput_ops_s": ok / duration,
            "error_rate": (errors / attempted) if attempted else None,
            "contention_failure_rate": (sum(n for k, n in m.errors.items() if k in RETRYABLE) / attempted)
            if attempted else None,
            "other_error_rate": (sum(n for k, n in m.errors.items() if k not in RETRYABLE) / attempted)
            if attempted else None,
            "abort_rate": (aborted / attempted) if attempted else None,
            "retries": m.retries,
            "error_events": events,
            "errors_by_kind": dict(m.errors),
            "deadlock_rate": (events.get("deadlock", 0) / attempted) if attempted else None,
            "conflict_rate": (sum(events.get(k, 0) for k in ("write_conflict", "serialization", "lock_timeout"))
                              / attempted) if attempted else None,
            "read_share": (reads / attempted) if attempted else None,
            "latency_ms": overall.summary_ms(),
            "histogram": overall.to_dict(),
            "batch_means": batch_means(per_second_ops, per_second_hist),
            "steady_state": steady_state(per_second_ops),
            "warmup": {"seconds": warmup_s, "ops": sum(s.ok for s in rec.warmup.ops.values()),
                       "errors": sum(s.errors for s in rec.warmup.ops.values())},
            "discarded_after_window": rec.discarded,
            "error_samples": rec.error_samples,
        }

        tel_rows = telemetry.timeline(t_start, total_s)
        timeline = []
        for s in range(total_s):
            sec = rec.seconds.get(s)
            row = {"t": s, "phase": "warmup" if s < warmup_s else "measure",
                   "ops": sec.ok if sec else 0, "errors": sec.errors if sec else 0,
                   "aborted": sec.aborted if sec else 0}
            if sec and sec.hist.count:
                lat = sec.hist.summary_ms()
                row.update({"p50_ms": lat["p50"], "p95_ms": lat["p95"], "p99_ms": lat["p99"], "max_ms": lat["max"]})
            row.update({k: (round(v, 6) if isinstance(v, float) else v) for k, v in tel_rows[s].items()})
            timeline.append(row)
        result["timeline"] = timeline
        result["timeline_start"] = iso_utc_from_epoch(wall_start)
        result["telemetry"] = {"interval_s": 1.0, "sources": telemetry.sources(),
                               "summary": _telemetry_summary(tel_rows[warmup_s:total_s])}

        client_cores = [round(r["cpu_cores"], 3) for r in results]
        user_cores = [round(r.get("cpu_user_cores", r["cpu_cores"]), 3) for r in results]
        result["client"] = {
            "processes": len(results), "threads": [r["threads"] for r in results],
            "connect_s": connect_s, "cpu_cores": client_cores, "cpu_user_cores": user_cores,
            "cpu_cores_max": max(client_cores) if client_cores else None,
            "cpu_user_cores_max": max(user_cores) if user_cores else None,
            "stuck_threads": sum(r["stuck_threads"] for r in results),
            "failures": [f for r in results for f in r["failures"]],
        }
        result["host_stalls"] = stalls
        self._validate(result, cell)

    def _validate(self, result: dict[str, Any], cell: Cell) -> None:
        reasons: list[str] = []
        warnings: list[str] = []
        summary, client = result["summary"], result["client"]
        if self.cancelled:
            reasons.append("cancelled before the end of the measurement window")
        if summary["ops"] == 0:
            reasons.append("no operation completed in the measurement window")
        if client["failures"]:
            reasons.append(f"{len(client['failures'])} client(s) crashed or failed")
        if client["stuck_threads"]:
            reasons.append(f"{client['stuck_threads']} client(s) still blocked after the grace period")
        if not result["host_stalls"].get("valid", True):
            reasons.append(f"host stalled for {result['host_stalls'].get('stalled_s')}s during measurement")
        busy = client["cpu_user_cores_max"]
        if busy is not None and busy >= CLIENT_BOUND_CORES:
            reasons.append(f"client-bound: a worker process used {busy:.2f} cores of user CPU "
                           f"(>= {CLIENT_BOUND_CORES}); lower --threads-per-process")
        other = summary["other_error_rate"]
        if other is not None and other > MAX_ERROR_RATE:
            kinds = ", ".join(f"{k} {n}" for k, n in summary["errors_by_kind"].items() if k not in RETRYABLE)
            reasons.append(f"error rate {other:.2%} > {MAX_ERROR_RATE:.0%} ({kinds})")
        contention = summary["contention_failure_rate"]
        if contention:
            warnings.append(f"{contention:.2%} of operations still conflicted after {self.cfg.max_attempts} "
                            "attempts (counted as errors; a property of the engine under this contention)")
        missing = sum(op["not_found"] for name, op in result["operations"].items() if name in DATASET_LOOKUPS)
        if missing:
            reasons.append(f"{missing} lookups of dataset keys found no row: the data does not match the key model")
        cold = result.get("cold_restart")
        if cold and not cold["page_cache"]["dropped"]:
            reasons.append("cold run without a kernel page-cache drop "
                           f"({cold['page_cache']['error']}): only the engine's own cache was cold")
        drift = summary["steady_state"].get("drift")
        if cell.cache_mode == "warm" and drift is not None and abs(drift) > MAX_WARM_DRIFT:
            warnings.append(f"throughput drifted {drift:+.0%} from the first to the second half of the window "
                            "(longer warmup or duration recommended)")
        sources = result["telemetry"]["sources"]
        for name, src in sources.items():
            if src["error"] and not (name == "io" and src["samples"] == 0 and "cgroup v1" in (src["error"] or "")):
                warnings.append(f"telemetry source {name}: {src['error']}")
        if "container" not in sources:
            warnings.append(f"no container telemetry: {self.docker_error}")
        result["valid"] = not reasons
        result["invalid_reasons"] = reasons
        result["warnings"] = warnings


def iso_utc_from_epoch(ts: float) -> str:
    from datetime import UTC, datetime

    return iso_utc(datetime.fromtimestamp(ts, tz=UTC))


def _json(raw: str | None) -> Any:
    import json

    try:
        return json.loads(raw) if raw else None
    except ValueError:
        return None


def _telemetry_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}

    def values(key: str) -> list[float]:
        return [r[key] for r in rows if r.get(key) is not None]

    for key in ("cpu_cores", "cpu_percent", "cpu_throttled_ratio", "mem_rss_bytes", "mem_usage_bytes",
                "mem_page_cache_bytes", "read_iops", "write_iops", "read_bytes_per_s", "write_bytes_per_s",
                "commits_per_s", "rollbacks_per_s", "rows_read_per_s", "rows_written_per_s", "log_bytes_per_s",
                "deadlocks_per_s", "lock_waits_per_s", "connections", "cache_bytes"):
        vs = values(key)
        if vs:
            out[f"{key}_mean"] = sum(vs) / len(vs)
            out[f"{key}_max"] = max(vs)
    requests, misses = sum(values("cache_requests")), sum(values("cache_misses"))
    out["cache_requests"] = requests
    out["cache_misses"] = misses
    out["cache_hit_ratio"] = (1.0 - misses / requests) if requests else None
    out["seconds"] = len(rows)
    return out


# ---- matrices ---------------------------------------------------------------------------------
def run_matrix(settings: Settings, cfg: RunConfig, cells: list[Cell], *, profiles: list[str] | None = None,
               integrity_check: bool = True) -> dict[str, Any]:
    """Runs every cell (for each profile, after migrating the engines to it)."""
    matrix_id = new_run_id("matrix")
    profile_list: list[str | None] = list(profiles) if profiles else [None]
    total = len(cells) * len(profile_list)
    live = LiveStatus(settings.results_dir, matrix_id, total)
    live.acquire()
    engines = list(dict.fromkeys(c.engine for c in cells))
    summary: dict[str, Any] = {"matrix_id": matrix_id, "started_at": iso_utc(utc_now()), "runs": [],
                               "profiles": profiles, "config": asdict(cfg)}
    state = "failed"
    try:
        runner = Runner(settings, cfg, live, matrix_id)
        position = 0
        for profile in profile_list:
            if profile is not None:
                _migrate(settings, engines, profile, live)
                runner.cfg = RunConfig(**{**asdict(cfg), "expect_profile": profile})
            for cell in cells:
                if runner.cancelled or live.cancel_requested():
                    runner.cancelled = True
                    break
                position += 1
                log.info("[%d/%d] %s %s c=%d %s rep %d%s", position, total, cell.engine, cell.workload,
                         cell.concurrency, cell.cache_mode, cell.repetition, f" ({profile})" if profile else "")
                res = runner.run_cell(cell, position)
                entry = {"run_id": res["run_id"], "status": res["status"], "valid": res.get("valid"),
                         **asdict(cell), "profile": res["cell"].get("profile"),
                         "throughput_ops_s": (res.get("summary") or {}).get("throughput_ops_s"),
                         "p95_ms": ((res.get("summary") or {}).get("latency_ms") or {}).get("p95"),
                         "p99_ms": ((res.get("summary") or {}).get("latency_ms") or {}).get("p99"),
                         "error": res.get("error"), "invalid_reasons": res.get("invalid_reasons")}
                summary["runs"].append(entry)
                live.state["runs"].append(entry)
                live.write(completed_runs=len(summary["runs"]))
                _log_run(res)
                if cfg.cooldown_s and position < total:
                    time.sleep(cfg.cooldown_s)
            if runner.cancelled:
                break
        if integrity_check and not runner.cancelled:
            live.write(current={"phase": "integrity check"})
            summary["integrity"] = integrity(settings, engines)
        state = "cancelled" if runner.cancelled else "finished"
    except BaseException as exc:
        summary["error"] = f"{type(exc).__name__}: {exc}"
        if isinstance(exc, KeyboardInterrupt):
            state = "cancelled"
        raise
    finally:
        summary["finished_at"] = iso_utc(utc_now())
        summary["state"] = state
        write_result(settings.results_dir, "matrix", matrix_id, summary)
        live.finish(state)
    return summary


def _migrate(settings: Settings, engines: list[str], profile: str, live: LiveStatus) -> None:
    from datagen.seed import run_schema

    for engine in engines:
        live.write(current={"phase": f"migrating {engine} to {profile}"})
        log.info("migrating %s to the %s profile ...", engine, profile)
        seconds = run_schema(settings, "migrate", engine, profile)
        log.info("%s is %s after %.1fs", engine, profile, seconds)


def integrity(settings: Settings, engines: list[str]) -> dict[str, Any]:
    """Cross-table invariants after benchmark writes; any mismatch means lost atomicity."""
    from datagen.verify import invariant_checks

    out: dict[str, Any] = {}
    for engine in engines:
        t0 = time.perf_counter()
        try:
            checks = invariant_checks(engine, settings)
            out[engine] = {"ok": not any(checks.values()), "checks": checks,
                           "duration_s": round(time.perf_counter() - t0, 3)}
        except Exception as exc:
            out[engine] = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
        log.info("integrity %s: %s", engine, out[engine])
    return out


def _log_run(res: dict[str, Any]) -> None:
    s = res.get("summary") or {}
    lat = s.get("latency_ms") or {}
    if res["status"] != "ok":
        log.info("  -> %s: %s", res["status"], res.get("error"))
        return
    log.info("  -> %.1f ops/s  p50 %s ms  p95 %s ms  p99 %s ms  errors %.3f%%  %s",
             s.get("throughput_ops_s", 0.0), lat.get("p50"), lat.get("p95"), lat.get("p99"),
             100 * (s.get("error_rate") or 0.0), "valid" if res.get("valid") else
             f"INVALID: {'; '.join(res.get('invalid_reasons') or [])}")


def parse_engines(raw: str | None) -> list[str]:
    names = [e for e in (raw or " ".join(ENGINES)).replace(",", " ").split() if e]
    unknown = [e for e in names if e not in ENGINES]
    if unknown or not names:
        raise ValueError(f"engines must be some of {', '.join(ENGINES)}, got {raw!r}")
    return list(dict.fromkeys(names))


def parse_ints(raw: str) -> list[int]:
    values = [int(x) for x in raw.replace(",", " ").split()]
    if not values or any(v < 1 for v in values):
        raise ValueError(f"expected positive integers, got {raw!r}")
    return list(dict.fromkeys(values))


def parse_cache_modes(raw: str) -> list[str]:
    modes = [m.strip().lower() for m in raw.replace(",", " ").split() if m.strip()]
    if not modes or any(m not in CACHE_MODES for m in modes):
        raise ValueError(f"cache modes must be some of {', '.join(CACHE_MODES)}, got {raw!r}")
    return list(dict.fromkeys(modes))


__all__ = ["CACHE_MODES", "Cell", "RunConfig", "Runner", "integrity", "parse_cache_modes", "parse_engines",
           "parse_ints", "plan_matrix", "run_matrix", "split_clients"]
