"""Load pipeline ordering, accounting and failure handling, with in-memory streams."""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from datagen.chunks import PHASES, chunk_counts
from datagen.loaders.base import LoadError, Stream
from datagen.pipeline import Pipeline, segments
from datagen.plan import Layout, build_plan
from datagen.spec import DatasetSpec
from datagen.tables import fold_checks


class RecordingStream(Stream):
    def __init__(self, log: list, stream_no: int, fail_on: int | None = None):
        self.log, self.stream_no, self.fail_on, self.closed = log, stream_no, fail_on, False

    def load(self, chunk):
        if chunk.index == self.fail_on:
            raise LoadError(f"injected failure on chunk {chunk.index}")
        self.log.append((self.stream_no, chunk.phase, chunk.index, chunk.rows, b"".join(
            p.payload for p in chunk.parts)))

    def close(self):
        self.closed = True


@pytest.fixture(scope="module")
def saved_plan(tmp_path_factory):
    spec = DatasetSpec.build("0.002", 11)
    plan = build_plan(spec, Layout.from_batch_rows(2_000))
    directory = tmp_path_factory.mktemp("plan")
    plan.save(directory)
    return plan, str(directory)


def test_segments_cover_every_chunk_once():
    for n in (0, 1, 5, 17):
        for s in (1, 2, 3, 8):
            segs = segments(n, s)
            assert [i for seg in segs for i in seg] == list(range(n))
            assert len(segs) <= max(1, min(s, n))


@pytest.mark.parametrize("streams", [1, 3])
def test_streams_load_contiguous_ascending_segments(saved_plan, streams):
    plan, plan_dir = saved_plan
    log: list = []
    opened: list[RecordingStream] = []
    lock = threading.Lock()

    def open_stream(i):
        s = RecordingStream(log, i)
        with lock:
            opened.append(s)
        return s

    sent: dict[str, dict[str, int]] = {}
    with ThreadPoolExecutor(4) as pool:
        pipe = Pipeline(pool, plan_dir, "csv", streams=streams, prefetch=2)
        for phase in PHASES:
            stats = pipe.run_phase(phase, chunk_counts(plan)[phase], open_stream)
            assert len(stats.chunks) == chunk_counts(plan)[phase]
            summary = stats.summary()
            assert summary["rows"] == sum(r for _, ph, _, r, _ in log if ph == phase)
            assert 0 <= summary["client_wait_fraction"] <= 1 and summary["chunk_commit_ms"]["p50"] is not None
            assert sum(b["rows"] for b in summary["timeline"]) == summary["rows"]
            for table, agg in stats.checks.items():
                fold_checks(sent.setdefault(table, {}), agg)
    assert sent == plan.manifest["tables"]
    assert all(s.closed for s in opened)
    for phase in PHASES:
        per_stream: dict[int, list[int]] = {}
        for stream_no, ph, index, _, _ in log:
            if ph == phase:
                per_stream.setdefault(stream_no, []).append(index)
        for indexes in per_stream.values():
            assert indexes == list(range(indexes[0], indexes[0] + len(indexes)))  # in key order, no gaps


def test_payloads_do_not_depend_on_stream_count(saved_plan):
    plan, plan_dir = saved_plan

    def run(streams: int) -> bytes:
        log: list = []
        with ThreadPoolExecutor(3) as pool:
            Pipeline(pool, plan_dir, "csv", streams=streams, prefetch=1).run_phase(
                "orders", chunk_counts(plan)["orders"], lambda i: RecordingStream(log, i))
        return b"".join(payload for *_, payload in sorted(log, key=lambda e: e[2]))

    assert run(1) == run(4)


def test_failure_stops_all_streams_and_closes_connections(saved_plan):
    plan, plan_dir = saved_plan
    n = chunk_counts(plan)["orders"]
    assert n >= 6
    log: list = []
    opened: list[RecordingStream] = []

    def open_stream(i):
        s = RecordingStream(log, i, fail_on=1)  # stream 0 fails on its second chunk
        opened.append(s)
        return s

    with ThreadPoolExecutor(2) as pool, pytest.raises(LoadError, match="chunk 1"):
        Pipeline(pool, plan_dir, "csv", streams=2, prefetch=2).run_phase("orders", n, open_stream)
    assert all(s.closed for s in opened)
    assert len(log) < n


def test_connection_failure_closes_opened_streams(saved_plan):
    plan, plan_dir = saved_plan
    opened: list[RecordingStream] = []

    def open_stream(i):
        if i == 1:
            raise ConnectionError("refused")
        s = RecordingStream([], i)
        opened.append(s)
        return s

    with ThreadPoolExecutor(2) as pool, pytest.raises(ConnectionError):
        Pipeline(pool, plan_dir, "csv", streams=2, prefetch=1).run_phase("users", 2, open_stream)
    assert opened and all(s.closed for s in opened)
