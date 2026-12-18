"""1-second telemetry of the database under test, recorded alongside every run.

Three samplers run in the runner process, each in its own thread:

  container  the Docker SDK stats stream of the engine's container (the daemon
             emits one sample per second): CPU time and CFS throttling, memory
             (anonymous RSS, page cache, usage), block-I/O bytes
  io         the container's cgroup v2 io.stat (read/write operations and bytes),
             read once a second through `docker exec`: on cgroup v2 hosts the
             stats API reports I/O bytes but no operation counts, so IOPS come
             from here (on cgroup v1 the stats API has them and this sampler stops)
  engine     the engine's own counters over a dedicated connection: cache
             requests and misses (-> hit ratio), commits, rollbacks, rows read and
             written, log bytes, deadlocks / lock waits, connections

Samplers record raw cumulative counters with the monotonic time they were taken;
rates are computed afterwards from consecutive samples and bucketed into the
run's seconds, so a late sample never distorts a rate. Telemetry is best effort:
a sampler that fails records why and the run goes on; the result says which
sources were available.
"""

from __future__ import annotations

import contextlib
import logging
import re
import threading
import time
from datetime import datetime
from typing import Any

from polybench_common.settings import Settings

log = logging.getLogger("benchengine.telemetry")

INTERVAL_S = 1.0
_RFC3339 = re.compile(r"^(.*?)(\.\d+)?([+-]\d\d:\d\d)$")


def parse_docker_time(text: str | None) -> int | None:
    """RFC 3339 with nanoseconds ('2026-12-18T10:15:30.123456789Z') -> epoch ns."""
    if not text or text.startswith("0001-01-01"):
        return None
    m = _RFC3339.match(text.replace("Z", "+00:00"))
    if m is None:
        return None
    base, frac, tz = m.groups()
    seconds = int(datetime.fromisoformat(base + tz).timestamp())
    return seconds * 1_000_000_000 + int((frac or ".0")[1:10].ljust(9, "0"))


def _io_sum(entries: list[dict] | None, op: str) -> int | None:
    if not entries:
        return None
    return sum(int(e.get("value") or 0) for e in entries if str(e.get("op", "")).lower() == op)


def parse_container_stats(raw: dict[str, Any]) -> dict[str, Any]:
    cpu = raw.get("cpu_stats") or {}
    mem = raw.get("memory_stats") or {}
    stats = mem.get("stats") or {}
    blk = raw.get("blkio_stats") or {}
    throttling = cpu.get("throttling_data") or {}
    return {
        "read_ns": parse_docker_time(raw.get("read")),
        "cpu_ns": (cpu.get("cpu_usage") or {}).get("total_usage"),
        "online_cpus": cpu.get("online_cpus"),
        "periods": throttling.get("periods"),
        "throttled_periods": throttling.get("throttled_periods"),
        "mem_usage": mem.get("usage"),
        "mem_limit": mem.get("limit"),
        "mem_rss": stats.get("anon", stats.get("rss")),
        "mem_file": stats.get("file", stats.get("cache")),
        "mem_inactive_file": stats.get("inactive_file", stats.get("total_inactive_file")),
        "io_read_bytes": _io_sum(blk.get("io_service_bytes_recursive"), "read"),
        "io_write_bytes": _io_sum(blk.get("io_service_bytes_recursive"), "write"),
        "io_read_ops": _io_sum(blk.get("io_serviced_recursive"), "read"),
        "io_write_ops": _io_sum(blk.get("io_serviced_recursive"), "write"),
        "pids": (raw.get("pids_stats") or {}).get("current"),
    }


def parse_io_stat(text: str) -> dict[str, int]:
    """cgroup v2 io.stat: '<maj:min> rbytes=.. wbytes=.. rios=.. wios=.. dbytes=.. dios=..' per device."""
    totals = {"rbytes": 0, "wbytes": 0, "rios": 0, "wios": 0}
    for line in text.splitlines():
        for field in line.split()[1:]:
            key, _, value = field.partition("=")
            if key in totals and value.isdigit():
                totals[key] += int(value)
    return totals


# ---- engine counters ---------------------------------------------------------------------
_PG_QUERY = (
    "SELECT d.blks_hit, d.blks_read, d.xact_commit, d.xact_rollback, d.deadlocks, d.tup_returned, "
    "d.tup_fetched, d.tup_inserted, d.tup_updated, d.temp_bytes, d.numbackends, w.wal_bytes "
    "FROM pg_stat_database d CROSS JOIN pg_stat_wal w WHERE d.datname = current_database()")
_PG_FIELDS = ("blks_hit", "blks_read", "xact_commit", "xact_rollback", "deadlocks", "tup_returned", "tup_fetched",
              "tup_inserted", "tup_updated", "temp_bytes", "numbackends", "wal_bytes")

_MYSQL_FIELDS = (
    "Innodb_buffer_pool_read_requests", "Innodb_buffer_pool_reads", "Innodb_buffer_pool_pages_data",
    "Innodb_buffer_pool_pages_dirty", "Innodb_page_size", "Innodb_rows_read", "Innodb_rows_inserted",
    "Innodb_rows_updated", "Innodb_rows_deleted", "Innodb_row_lock_waits", "Innodb_row_lock_time",
    "Innodb_os_log_written", "Com_commit", "Com_rollback", "Threads_connected", "Threads_running")
_MYSQL_QUERY = ("SHOW GLOBAL STATUS WHERE Variable_name IN ("
                + ", ".join(f"'{f}'" for f in _MYSQL_FIELDS) + ")")


def _mongo_sample(status: dict[str, Any]) -> dict[str, int]:
    cache = (status.get("wiredTiger") or {}).get("cache") or {}
    wt_log = (status.get("wiredTiger") or {}).get("log") or {}
    ops = status.get("opcounters") or {}
    txn = status.get("transactions") or {}
    doc = ((status.get("metrics") or {}).get("document")) or {}
    conns = status.get("connections") or {}
    out = {
        "pages_requested": cache.get("pages requested from the cache"),
        "pages_read_into_cache": cache.get("pages read into cache"),
        "cache_bytes": cache.get("bytes currently in the cache"),
        "cache_dirty_bytes": cache.get("tracked dirty bytes in the cache"),
        "cache_max_bytes": cache.get("maximum bytes configured"),
        "log_bytes_written": wt_log.get("log bytes written"),
        "op_query": ops.get("query"), "op_insert": ops.get("insert"), "op_update": ops.get("update"),
        "op_command": ops.get("command"), "op_getmore": ops.get("getmore"),
        "txn_committed": txn.get("totalCommitted"), "txn_aborted": txn.get("totalAborted"),
        "doc_returned": doc.get("returned"), "doc_inserted": doc.get("inserted"), "doc_updated": doc.get("updated"),
        "connections": conns.get("current"),
    }
    return {k: int(v) for k, v in out.items() if v is not None}


# engine -> normalised metric -> (kind, function of a raw sample)
def _get(*keys: str):
    return lambda s: (sum(s[k] for k in keys) if all(k in s and s[k] is not None for k in keys) else None)


NORMALISED: dict[str, dict[str, tuple[str, Any]]] = {
    "postgres": {
        "cache_requests": ("counter", _get("blks_hit", "blks_read")),
        "cache_misses": ("counter", _get("blks_read")),
        "commits": ("counter", _get("xact_commit")),
        "rollbacks": ("counter", _get("xact_rollback")),
        "rows_read": ("counter", _get("tup_returned")),
        "rows_written": ("counter", _get("tup_inserted", "tup_updated")),
        "log_bytes": ("counter", _get("wal_bytes")),
        "deadlocks": ("counter", _get("deadlocks")),
        "connections": ("gauge", _get("numbackends")),
    },
    "mysql": {
        "cache_requests": ("counter", _get("Innodb_buffer_pool_read_requests")),
        "cache_misses": ("counter", _get("Innodb_buffer_pool_reads")),
        "commits": ("counter", _get("Com_commit")),
        "rollbacks": ("counter", _get("Com_rollback")),
        "rows_read": ("counter", _get("Innodb_rows_read")),
        "rows_written": ("counter", _get("Innodb_rows_inserted", "Innodb_rows_updated")),
        "log_bytes": ("counter", _get("Innodb_os_log_written")),
        "lock_waits": ("counter", _get("Innodb_row_lock_waits")),
        "connections": ("gauge", _get("Threads_connected")),
        "cache_bytes": ("gauge", lambda s: (s["Innodb_buffer_pool_pages_data"] * s["Innodb_page_size"]
                                            if "Innodb_buffer_pool_pages_data" in s and "Innodb_page_size" in s
                                            else None)),
    },
    "mongo": {
        "cache_requests": ("counter", _get("pages_requested")),
        "cache_misses": ("counter", _get("pages_read_into_cache")),
        "commits": ("counter", _get("txn_committed")),
        "rollbacks": ("counter", _get("txn_aborted")),
        "rows_read": ("counter", _get("doc_returned")),
        "rows_written": ("counter", _get("doc_inserted", "doc_updated")),
        "log_bytes": ("counter", _get("log_bytes_written")),
        "connections": ("gauge", _get("connections")),
        "cache_bytes": ("gauge", _get("cache_bytes")),
    },
}


class EngineCounters:
    """Reads the raw counters of one engine (one dedicated connection)."""

    def __init__(self, engine: str, settings: Settings) -> None:
        self.engine = engine
        self.settings = settings
        self._conn: Any = None

    def _open(self) -> None:
        from polybench_common.clients import mongo_client, mysql_connect, pg_connect

        if self.engine == "postgres":
            self._conn = pg_connect(self.settings.postgres, autocommit=True, application_name="polybench-telemetry")
        elif self.engine == "mysql":
            self._conn = mysql_connect(self.settings.mysql, autocommit=True)
        else:
            self._conn = mongo_client(self.settings.mongo, appname="polybench-telemetry", maxPoolSize=1)

    def sample(self) -> dict[str, int]:
        if self._conn is None:
            self._open()
        if self.engine == "postgres":
            row = self._conn.execute(_PG_QUERY).fetchone()
            return {k: int(v) for k, v in zip(_PG_FIELDS, row, strict=True) if v is not None}
        if self.engine == "mysql":
            with self._conn.cursor() as cur:
                cur.execute(_MYSQL_QUERY)
                return {name: int(value) for name, value in cur.fetchall() if str(value).lstrip("-").isdigit()}
        status = self._conn.admin.command({"serverStatus": 1, "repl": 0, "locks": 0, "network": 0,
                                           "tcmalloc": 0, "asserts": 0})
        return _mongo_sample(status)

    def close(self) -> None:
        if self._conn is not None:
            with contextlib.suppress(Exception):
                self._conn.close()
            self._conn = None


class _Sampler(threading.Thread):
    def __init__(self, name: str) -> None:
        super().__init__(name=f"telemetry-{name}", daemon=True)
        self.source = name
        self.samples: list[dict[str, Any]] = []
        self.error: str | None = None
        self.stop_event = threading.Event()

    def stop(self) -> None:
        self.stop_event.set()

    def _fail(self, exc: BaseException) -> None:
        self.error = f"{type(exc).__name__}: {exc}"[:500]
        log.warning("telemetry source %s stopped: %s", self.source, self.error)


class ContainerStatsSampler(_Sampler):
    def __init__(self, container: Any) -> None:
        super().__init__("container")
        self.container = container

    def run(self) -> None:
        try:
            for raw in self.container.stats(stream=True, decode=True):
                if self.stop_event.is_set():
                    return
                sample = parse_container_stats(raw)
                sample["mono_ns"] = time.monotonic_ns()
                self.samples.append(sample)
        except Exception as exc:
            if not self.stop_event.is_set():
                self._fail(exc)


class IoStatSampler(_Sampler):
    def __init__(self, container: Any) -> None:
        super().__init__("io")
        self.container = container

    def run(self) -> None:
        next_t = time.monotonic()
        while not self.stop_event.is_set():
            try:
                code, out = self.container.exec_run(["cat", "/sys/fs/cgroup/io.stat"], stdout=True, stderr=False)
            except Exception as exc:
                self._fail(exc)
                return
            if code != 0:
                self.error = "no cgroup v2 io.stat in the container (cgroup v1: IOPS come from the stats API)"
                return
            sample: dict[str, Any] = parse_io_stat(out.decode("utf-8", "replace"))
            sample["mono_ns"] = time.monotonic_ns()
            self.samples.append(sample)
            next_t += INTERVAL_S
            self.stop_event.wait(max(0.0, next_t - time.monotonic()))


class EngineSampler(_Sampler):
    def __init__(self, engine: str, settings: Settings) -> None:
        super().__init__("engine")
        self.counters = EngineCounters(engine, settings)

    def run(self) -> None:
        next_t = time.monotonic()
        failures = 0
        while not self.stop_event.is_set():
            try:
                sample: dict[str, Any] = self.counters.sample()
                sample["mono_ns"] = time.monotonic_ns()
                self.samples.append(sample)
                failures = 0
            except Exception as exc:
                failures += 1
                self.counters.close()
                if failures >= 5:
                    self._fail(exc)
                    return
            next_t += INTERVAL_S
            self.stop_event.wait(max(0.0, next_t - time.monotonic()))
        self.counters.close()


class Telemetry:
    def __init__(self, engine: str, settings: Settings, container: Any | None) -> None:
        self.engine = engine
        self.samplers: list[_Sampler] = [EngineSampler(engine, settings)]
        self.container_unavailable: str | None = None
        if container is not None:
            self.samplers += [ContainerStatsSampler(container), IoStatSampler(container)]

    def start(self) -> None:
        for s in self.samplers:
            s.start()

    def stop(self) -> None:
        for s in self.samplers:
            s.stop()
        for s in self.samplers:
            if s.ident is not None:  # started
                s.join(timeout=5.0)

    def source(self, name: str) -> _Sampler | None:
        return next((s for s in self.samplers if s.source == name), None)

    def latest(self) -> dict[str, Any]:
        """Most recent per-second rates, for the live status file."""
        out: dict[str, Any] = {}
        c = self.source("container")
        if c is not None and len(c.samples) >= 2:
            out.update(_container_rates(c.samples[-2], c.samples[-1]))
        e = self.source("engine")
        if e is not None and len(e.samples) >= 2:
            out.update(_engine_rates(self.engine, e.samples[-2], e.samples[-1]))
        if out.get("_cache_requests"):
            out["cache_hit_ratio"] = max(0.0, 1.0 - out.get("_cache_misses", 0) / out["_cache_requests"])
        return {k: v for k, v in out.items() if not k.startswith("_")}

    # ---- assembly ------------------------------------------------------------------------
    def timeline(self, t_start_ns: int, n_seconds: int) -> list[dict[str, Any]]:
        """Per-second metrics for seconds [0, n_seconds) since t_start."""
        buckets: list[dict[str, list]] = [dict() for _ in range(n_seconds)]

        def add(mono_ns: int, values: dict[str, Any]) -> None:
            s = (mono_ns - t_start_ns) // 1_000_000_000
            if 0 <= s < n_seconds:
                for k, v in values.items():
                    if v is not None:
                        buckets[s].setdefault(k, []).append(v)

        for name, fn in (("container", _container_rates), ("io", _io_rates)):
            src = self.source(name)
            if src is not None:
                for a, b in zip(src.samples, src.samples[1:], strict=False):
                    add(b["mono_ns"], fn(a, b))
        eng = self.source("engine")
        if eng is not None:
            for a, b in zip(eng.samples, eng.samples[1:], strict=False):
                add(b["mono_ns"], _engine_rates(self.engine, a, b))

        out = []
        for values in buckets:
            row: dict[str, Any] = {}
            for k, vs in values.items():
                row[k] = sum(vs) if k.startswith("_") else (sum(vs) / len(vs))
            requests, misses = row.pop("_cache_requests", None), row.pop("_cache_misses", None)
            if requests is not None:
                row["cache_requests"] = requests
                row["cache_misses"] = misses or 0
                if requests:
                    row["cache_hit_ratio"] = max(0.0, 1.0 - (misses or 0) / requests)
            out.append(row)
        return out

    def sources(self) -> dict[str, Any]:
        return {s.source: {"samples": len(s.samples), "error": s.error} for s in self.samplers}


def _rate(a: dict, b: dict, key: str, dt: float) -> float | None:
    if a.get(key) is None or b.get(key) is None or dt <= 0:
        return None
    return max(0.0, (b[key] - a[key]) / dt)


def _container_rates(a: dict, b: dict) -> dict[str, Any]:
    if a.get("read_ns") and b.get("read_ns"):
        dt = (b["read_ns"] - a["read_ns"]) / 1e9
    else:
        dt = (b["mono_ns"] - a["mono_ns"]) / 1e9
    out: dict[str, Any] = {}
    cpu = _rate(a, b, "cpu_ns", dt)
    if cpu is not None:
        out["cpu_cores"] = cpu / 1e9
        out["cpu_percent"] = cpu / 1e7          # 100% = one full core, like `docker stats`
    if a.get("periods") is not None and b.get("periods") is not None and b["periods"] > a["periods"]:
        out["cpu_throttled_ratio"] = (b["throttled_periods"] - a["throttled_periods"]) / (b["periods"] - a["periods"])
    if b.get("mem_rss") is not None:
        out["mem_rss_bytes"] = b["mem_rss"]
    if b.get("mem_usage") is not None:
        out["mem_usage_bytes"] = b["mem_usage"] - (b.get("mem_inactive_file") or 0)
    if b.get("mem_file") is not None:
        out["mem_page_cache_bytes"] = b["mem_file"]
    out["read_bytes_per_s"] = _rate(a, b, "io_read_bytes", dt)
    out["write_bytes_per_s"] = _rate(a, b, "io_write_bytes", dt)
    if a.get("io_read_ops") is not None:
        out["read_iops"] = _rate(a, b, "io_read_ops", dt)
        out["write_iops"] = _rate(a, b, "io_write_ops", dt)
    return out


def _io_rates(a: dict, b: dict) -> dict[str, Any]:
    dt = (b["mono_ns"] - a["mono_ns"]) / 1e9
    return {"read_iops": _rate(a, b, "rios", dt), "write_iops": _rate(a, b, "wios", dt),
            "read_bytes_per_s": _rate(a, b, "rbytes", dt), "write_bytes_per_s": _rate(a, b, "wbytes", dt)}


def _engine_rates(engine: str, a: dict, b: dict) -> dict[str, Any]:
    dt = (b["mono_ns"] - a["mono_ns"]) / 1e9
    out: dict[str, Any] = {}
    for name, (kind, fn) in NORMALISED[engine].items():
        vb = fn(b)
        if vb is None:
            continue
        if kind == "gauge":
            out[name] = vb
            continue
        va = fn(a)
        if va is None or dt <= 0:
            continue
        delta = max(0, vb - va)
        if name in ("cache_requests", "cache_misses"):
            out[f"_{name}"] = delta          # summed per second, then turned into a ratio
        else:
            out[f"{name}_per_s"] = delta / dt
    return out
