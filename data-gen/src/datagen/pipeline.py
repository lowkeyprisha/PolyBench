"""Streaming load pipeline: generator processes -> bounded prefetch -> N load streams.

Each phase splits its chunks into `streams` contiguous key segments; stream i loads
segment i in ascending key order over its own connection. Every stream therefore
appends to its own region of the primary-key B-tree / clustered index (on the
partitioned orders table, often its own partitions), and the physical layout is
the same on every run. With streams=1 the load is strictly sequential.

Generation runs ahead in worker processes, bounded per stream by `prefetch`, so the
client holds at most streams x prefetch encoded chunks: memory stays flat at any
scale. Connections are opened and the prefetch windows filled before a phase's
clock starts, so wall time covers loading only. Time is split per chunk into
  load_s   inside the database call (send + server work + durable commit)
  wait_s   waiting for the generator (client-side stall)
A phase whose streams spent more than 5% of their time waiting is flagged
client-bound: its throughput would be a property of the generator host, not the
database, and the result says so.
"""

from __future__ import annotations

import logging
import math
import threading
import time
from collections import deque
from collections.abc import Callable, Iterator
from concurrent.futures import Executor, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from typing import Any

from polybench_common.stalls import StallMonitor

from .chunks import Chunk
from .loaders.base import Stream
from .tables import fold_checks
from .worker import build_chunk_task

log = logging.getLogger("datagen.pipeline")

CLIENT_BOUND_WAIT_FRACTION = 0.05
PROGRESS_INTERVAL_S = 10.0


@dataclass
class ChunkStat:
    stream: int
    index: int
    start_s: float      # offset from the phase start
    load_s: float
    wait_s: float
    rows: int
    logical_rows: int
    nbytes: int


@dataclass
class PhaseStats:
    phase: str
    streams: int
    chunks: list[ChunkStat] = field(default_factory=list)
    wall_s: float = 0.0
    fill_s: float = 0.0   # filling the prefetch windows before the clock started (not in wall_s)
    checks: dict[str, dict[str, int]] = field(default_factory=dict)
    entities: int = 0
    host: dict[str, Any] = field(default_factory=dict)  # StallMonitor report for the timed region

    @property
    def rows(self) -> int:
        return sum(c.rows for c in self.chunks)

    @property
    def logical_rows(self) -> int:
        return sum(c.logical_rows for c in self.chunks)

    @property
    def nbytes(self) -> int:
        return sum(c.nbytes for c in self.chunks)

    def summary(self) -> dict[str, Any]:
        wall = max(self.wall_s, 1e-9)
        load = sum(c.load_s for c in self.chunks)
        wait = sum(c.wait_s for c in self.chunks)
        stream_time = max(wall * self.streams, 1e-9)
        lat = sorted(c.load_s * 1000 for c in self.chunks)
        return {
            "phase": self.phase,
            "streams": self.streams,
            "chunks": len(self.chunks),
            "rows": self.rows,
            "logical_rows": self.logical_rows,
            "entities": self.entities,
            "bytes": self.nbytes,
            "wall_s": round(self.wall_s, 4),
            "fill_s": round(self.fill_s, 4),
            "rows_per_s": round(self.rows / wall, 1),
            "logical_rows_per_s": round(self.logical_rows / wall, 1),
            "mb_per_s": round(self.nbytes / wall / 1e6, 3),
            "db_busy_fraction": round(load / stream_time, 4),
            "client_wait_fraction": round(wait / stream_time, 4),
            "client_bound": wait / stream_time > CLIENT_BOUND_WAIT_FRACTION,
            "measurement_valid": self.host.get("valid", True),
            "host_stalls": self.host,
            "chunk_commit_ms": {
                "p50": _pct(lat, 50), "p95": _pct(lat, 95), "p99": _pct(lat, 99),
                "max": round(lat[-1], 3) if lat else None,
            },
            "timeline": self.timeline(),
        }

    def timeline(self, bucket_s: float = 1.0) -> list[dict[str, float]]:
        """Rows committed per second of the phase (for ingestion-rate charts)."""
        if not self.chunks:
            return []
        n = int(self.wall_s // bucket_s) + 1
        rows = [0] * n
        for c in self.chunks:
            rows[min(n - 1, int((c.start_s + c.load_s) // bucket_s))] += c.rows
        return [{"t_s": round(i * bucket_s, 3), "rows": r} for i, r in enumerate(rows)]

    def chunk_table(self) -> dict[str, list]:
        """Column-oriented per-chunk records (compact in JSON)."""
        cs = sorted(self.chunks, key=lambda c: c.index)
        return {
            "index": [c.index for c in cs], "stream": [c.stream for c in cs],
            "start_s": [round(c.start_s, 4) for c in cs], "load_s": [round(c.load_s, 4) for c in cs],
            "wait_s": [round(c.wait_s, 4) for c in cs], "rows": [c.rows for c in cs],
            "bytes": [c.nbytes for c in cs],
        }


def _pct(sorted_values: list[float], p: float) -> float | None:
    if not sorted_values:
        return None
    rank = max(0, min(len(sorted_values) - 1, math.ceil(p / 100 * len(sorted_values)) - 1))  # nearest rank
    return round(sorted_values[rank], 3)


def segments(n_chunks: int, streams: int) -> list[range]:
    streams = max(1, min(streams, n_chunks)) if n_chunks else 1
    bounds = [n_chunks * i // streams for i in range(streams + 1)]
    return [range(bounds[i], bounds[i + 1]) for i in range(streams)]


class Pipeline:
    def __init__(self, executor: Executor, plan_dir: str, fmt: str, streams: int, prefetch: int,
                 build: Callable[..., Chunk] = build_chunk_task):
        if streams < 1 or prefetch < 1:
            raise ValueError("streams and prefetch must be >= 1")
        self.executor = executor
        self.plan_dir = plan_dir
        self.fmt = fmt
        self.streams = streams
        self.prefetch = prefetch
        self.build = build

    def run_phase(self, phase: str, n_chunks: int, open_stream: Callable[[int], Stream]) -> PhaseStats:
        segs = [s for s in segments(n_chunks, self.streams) if len(s)]
        stats = PhaseStats(phase=phase, streams=len(segs))
        if not segs:
            return stats
        # Connect before the clock starts: the phase measures loading, not connection setup.
        opened: list[Stream] = []
        try:
            for i in range(len(segs)):
                opened.append(open_stream(i))
        except BaseException:
            for s in opened:
                s.close()
            raise

        # Fill every stream's prefetch window, also before the clock starts: generator
        # warm-up is not database time. From here on the generator only has to keep up.
        queues: list[tuple[deque[Future], Iterator[int]]] = [(deque(), iter(seg)) for seg in segs]

        def submit_next(q: deque[Future], it: Iterator[int]) -> None:
            index = next(it, None)
            if index is not None:
                q.append(self.executor.submit(self.build, self.plan_dir, self.fmt, phase, index))

        f0 = time.perf_counter()
        try:
            for q, it in queues:
                for _ in range(self.prefetch):
                    submit_next(q, it)
            wait([q[0] for q, _ in queues])
        except BaseException:
            for q, _ in queues:
                for fut in q:
                    fut.cancel()
            for s in opened:
                s.close()
            raise
        stats.fill_s = time.perf_counter() - f0

        stop = threading.Event()
        lock = threading.Lock()
        progress = {"rows": 0, "chunks": 0, "last_log": time.perf_counter()}
        monitor = StallMonitor().start()
        t0 = time.perf_counter()

        def run(stream_no: int, stream: Stream) -> None:
            pending, it = queues[stream_no]
            try:
                while pending and not stop.is_set():
                    w0 = time.perf_counter()
                    chunk: Chunk = pending.popleft().result()
                    w1 = time.perf_counter()
                    submit_next(pending, it)
                    stream.load(chunk)
                    w2 = time.perf_counter()
                    stat = ChunkStat(stream=stream_no, index=chunk.index, start_s=w1 - t0, load_s=w2 - w1,
                                     wait_s=w1 - w0, rows=chunk.rows, logical_rows=chunk.logical_rows,
                                     nbytes=chunk.nbytes)
                    with lock:
                        stats.chunks.append(stat)
                        stats.entities += chunk.entities
                        for table, agg in chunk.checks.items():
                            fold_checks(stats.checks.setdefault(table, {}), agg)
                        progress["rows"] += chunk.rows
                        progress["chunks"] += 1
                        now = time.perf_counter()
                        if now - progress["last_log"] >= PROGRESS_INTERVAL_S:
                            progress["last_log"] = now
                            log.info("  %s: %d/%d chunks, %d rows, %.0f rows/s", phase, progress["chunks"],
                                     n_chunks, progress["rows"], progress["rows"] / (now - t0))
            except BaseException:
                stop.set()
                raise
            finally:
                for fut in pending:
                    fut.cancel()

        try:
            with ThreadPoolExecutor(max_workers=len(segs), thread_name_prefix=f"load-{phase}") as threads:
                futures = [threads.submit(run, i, opened[i]) for i in range(len(segs))]
                errors = [f.exception() for f in futures]
        finally:
            stats.wall_s = time.perf_counter() - t0
            stats.host = monitor.stop().report()
            if not monitor.valid:
                log.warning("%s: the host stalled for %.1fs during the phase (suspend, VM pause or swapping);"
                            " its timings are invalid", phase, monitor.stalled_s)
            for s in opened:
                try:
                    s.close()
                except Exception:  # noqa: BLE001 - closing is best effort after a failure
                    log.debug("error while closing a %s stream", phase, exc_info=True)
        first_error = next((e for e in errors if e is not None), None)
        if first_error is not None:
            raise first_error
        if len(stats.chunks) != n_chunks:
            raise RuntimeError(f"{phase}: loaded {len(stats.chunks)} of {n_chunks} chunks")
        return stats
