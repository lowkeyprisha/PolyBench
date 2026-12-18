"""Worker process: hosts `threads` benchmark clients and reports one merged result.

Lifecycle (driven by the runner through a queue, an event and a shared array):
  1. connect every client (one connection each), then report ("ready", index)
  2. wait for `go`; read the phase boundaries [t_start, t_measure, t_end] (monotonic
     ns, a system-wide clock shared by all processes) from the shared array
  3. run the closed loop until t_end (or until the shared cancel flag is set)
  4. merge the clients' recorders and report ("result", index, payload)

The process also measures its own CPU time over the measurement window. Client
threads share one interpreter lock: a process using close to a full core is
saturated and its latencies include client-side queueing, so the runner flags it.
"""

from __future__ import annotations

import logging
import os
import threading
import time
import traceback
from dataclasses import dataclass
from pathlib import Path
from typing import Any

SHARED_T_START, SHARED_T_MEASURE, SHARED_T_END, SHARED_CANCEL = range(4)
JOIN_GRACE_S = 15.0


@dataclass(frozen=True)
class WorkerArgs:
    index: int
    engine: str
    workload: str
    threads: int
    first_client: int        # global index of this process's first client
    total_clients: int
    run_seed: int
    op_timeout_s: float
    max_attempts: int
    order_id_base: int
    ledger_id_base: int
    access_dir: str
    spec: dict
    run_id: str
    connect_timeout_s: float = 120.0


def _wait_until(t_ns: int, cancelled) -> None:
    while not cancelled():
        remaining = t_ns - time.monotonic_ns()
        if remaining <= 0:
            return
        time.sleep(min(remaining / 1e9, 0.05))


def process_main(args: WorkerArgs, queue: Any, go: Any, shared: Any, counters: Any) -> None:
    logging.basicConfig(level=logging.WARNING)
    try:
        _run(args, queue, go, shared, counters)
    except BaseException as exc:  # report anything, including import errors, to the runner
        queue.put(("error", args.index, f"{type(exc).__name__}: {exc}\n{traceback.format_exc()}"))


def _run(args: WorkerArgs, queue: Any, go: Any, shared: Any, counters: Any) -> None:
    from datagen.spec import DatasetSpec
    from polybench_common.settings import load_settings

    from .access import AccessModel, Sampler
    from .client import Client, IdBlock, Recorder
    from .stores import StoreFactory
    from .workloads import WORKLOADS

    settings = load_settings()
    spec = DatasetSpec.from_dict(args.spec)
    model = AccessModel.load(spec, Path(args.access_dir))
    workload = WORKLOADS[args.workload]
    appname = f"polybench-bench-{args.run_id}"
    factory = StoreFactory(args.engine, settings, threads=args.threads, op_timeout_s=args.op_timeout_s,
                           appname=appname)

    cancelled = lambda: bool(shared[SHARED_CANCEL])  # noqa: E731
    barrier = threading.Barrier(args.threads + 1)
    recorders: list[Recorder] = []
    failures: list[str] = []
    stores: list[Any] = []
    lock = threading.Lock()

    def client_thread(i: int) -> None:
        gid = args.first_client + i
        rec = Recorder()
        store = None
        try:
            store = factory.create()
            with lock:
                stores.append(store)
            client = Client(store, Sampler(model, args.run_seed, gid), workload,
                            order_ids=IdBlock(args.order_id_base, gid, args.total_clients),
                            ledger_ids=IdBlock(args.ledger_id_base, gid, args.total_clients),
                            max_attempts=args.max_attempts, rng_seed=(args.run_seed << 20) ^ gid)
        except BaseException as exc:
            with lock:
                failures.append(f"client {gid} could not connect: {type(exc).__name__}: {exc}")
            barrier.abort()
            return
        try:
            barrier.wait()
        except threading.BrokenBarrierError:
            return
        go.wait()
        if cancelled():
            return
        try:
            client.run(rec, shared[SHARED_T_START], shared[SHARED_T_MEASURE], shared[SHARED_T_END],
                       cancelled, counters, 2 * gid)
        except BaseException as exc:
            with lock:
                failures.append(f"client {gid} crashed: {type(exc).__name__}: {exc}\n{traceback.format_exc()}")
        finally:
            with lock:
                recorders.append(rec)

    threads = [threading.Thread(target=client_thread, args=(i,), name=f"client-{args.first_client + i}",
                                daemon=True) for i in range(args.threads)]
    t_connect = time.perf_counter()
    for t in threads:
        t.start()
    try:
        barrier.wait(timeout=args.connect_timeout_s)
    except threading.BrokenBarrierError:
        queue.put(("error", args.index, "; ".join(failures) or "clients did not connect in time"))
        return
    queue.put(("ready", args.index, round(time.perf_counter() - t_connect, 3)))

    go.wait()
    t_measure, t_end = shared[SHARED_T_MEASURE], shared[SHARED_T_END]
    _wait_until(t_measure, cancelled)
    # User CPU is the share spent holding the interpreter lock (Python and the drivers' C code);
    # kernel time (socket I/O) runs with the lock released, so it doesn't cap the clients.
    cpu0, wall0 = os.times(), time.monotonic_ns()
    _wait_until(t_end, cancelled)
    cpu1, wall1 = os.times(), time.monotonic_ns()

    deadline = time.monotonic() + args.op_timeout_s + JOIN_GRACE_S
    for t in threads:
        t.join(timeout=max(0.0, deadline - time.monotonic()))
    stuck = sum(1 for t in threads if t.is_alive())

    merged = Recorder()
    with lock:
        for rec in recorders:
            merged.merge(rec)
        for store in stores:
            store.close()
    factory.close()
    window_s = max(1e-9, (wall1 - wall0) / 1e9)
    queue.put(("result", args.index, {
        "recorder": merged,
        "threads": args.threads,
        "stuck_threads": stuck,
        "failures": failures,
        "cpu_user_s": cpu1.user - cpu0.user,
        "cpu_system_s": cpu1.system - cpu0.system,
        "window_s": window_s,
        "cpu_cores": (cpu1.user - cpu0.user + cpu1.system - cpu0.system) / window_s,
        "cpu_user_cores": (cpu1.user - cpu0.user) / window_s,
    }))
