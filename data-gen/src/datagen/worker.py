"""Entry points executed in generator worker processes.

Workers are started with the 'spawn' method (no inherited driver sockets or
threads). Each memory-maps the plan once and caches the order model, so a task
carries only (plan_dir, format, phase, index) and returns encoded bytes.
"""

from __future__ import annotations

import multiprocessing
import os
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from .chunks import Chunk, build_chunk
from .model import OrderModel
from .plan import Layout, Plan, ScanResult, scan_blocks
from .spec import DatasetSpec

_CONTEXTS: dict[str, tuple[Plan, OrderModel]] = {}


def _init_worker() -> None:
    # Generators are CPU-bound numpy code; keep BLAS/OpenMP pools single-threaded so
    # N workers use N cores, not N x cores.
    for var in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS"):
        os.environ.setdefault(var, "1")


def _context(plan_dir: str) -> tuple[Plan, OrderModel]:
    ctx = _CONTEXTS.get(plan_dir)
    if ctx is None:
        plan = Plan.load(Path(plan_dir), mmap=True)
        ctx = (plan, OrderModel.build(plan.spec))
        _CONTEXTS.clear()  # one plan per worker at a time
        _CONTEXTS[plan_dir] = ctx
    return ctx


def build_chunk_task(plan_dir: str, fmt: str, phase: str, index: int) -> Chunk:
    plan, model = _context(plan_dir)
    return build_chunk(plan, model, fmt, phase, index)


def scan_task(spec: DatasetSpec, layout: Layout, block_lo: int, block_hi: int) -> ScanResult:
    return scan_blocks(spec, layout, block_lo, block_hi)


def make_pool(workers: int) -> ProcessPoolExecutor:
    return ProcessPoolExecutor(max_workers=workers, mp_context=multiprocessing.get_context("spawn"),
                               initializer=_init_worker)


def pool_scan_map(pool: ProcessPoolExecutor):
    """Adapter for plan.build_plan(scan_map=...)."""
    def scan_map(_fn, args):
        return pool.map(scan_task, *zip(*args, strict=True))
    return scan_map
