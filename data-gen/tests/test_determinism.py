"""Same (scale, seed) -> byte-identical data, independent of batch size and process layout."""

from __future__ import annotations

import hashlib

import pytest

from datagen.chunks import PHASES, build_chunk, chunk_counts
from datagen.model import OrderModel
from datagen.plan import Layout, build_plan
from datagen.spec import DatasetSpec

from .conftest import SCALE, SEED, generate


def digests(ds) -> dict[str, str]:
    return {t: hashlib.sha256(b).hexdigest() for t, b in ds.csv.items()}


def test_batch_size_does_not_change_data(dataset):
    small_batches = generate(DatasetSpec.build(SCALE, SEED), batch_rows=3_000)
    assert digests(small_batches) == digests(dataset)
    assert [bytes(d) for d in small_batches.bson["orders"]] == [bytes(d) for d in dataset.bson["orders"]]
    assert small_batches.plan.fingerprint == dataset.plan.fingerprint


def test_seed_changes_data(dataset):
    other = build_plan(DatasetSpec.build(SCALE, SEED + 1), Layout.from_batch_rows(50_000))
    assert other.fingerprint != dataset.plan.fingerprint


def test_chunks_are_reproducible():
    spec = DatasetSpec.build("0.001", 3)
    plan = build_plan(spec, Layout.from_batch_rows(5_000))
    model = OrderModel.build(spec)
    counts = chunk_counts(plan)
    for phase in PHASES:
        index = counts[phase] - 1  # the last chunk is the partial one
        a = build_chunk(plan, model, "csv", phase, index)
        b = build_chunk(plan, model, "csv", phase, index)
        assert a.rows > 0 and [p.payload for p in a.parts] == [p.payload for p in b.parts]
        with pytest.raises(IndexError):
            build_chunk(plan, model, "csv", phase, counts[phase])


def test_parallel_plan_equals_serial_plan():
    """Pass 1 split across worker processes produces the identical plan."""
    from datagen.worker import make_pool, pool_scan_map

    spec = DatasetSpec.build("0.001", 5)
    layout = Layout.from_batch_rows(2_000)
    serial = build_plan(spec, layout)
    with make_pool(3) as pool:
        parallel = build_plan(spec, layout, parallelism=3, scan_map=pool_scan_map(pool))
    assert parallel.manifest == serial.manifest
    for name, arr in serial.arrays.items():
        assert (arr == parallel.arrays[name]).all(), name


def test_saved_plan_round_trips(tmp_path):
    spec = DatasetSpec.build("0.001", 5)
    plan = build_plan(spec, Layout.from_batch_rows(10_000))
    loaded = type(plan).load(plan.save(tmp_path / "plan"))
    assert loaded.manifest == plan.manifest and loaded.layout == plan.layout and loaded.spec == plan.spec
    assert all((loaded.arrays[k] == v).all() for k, v in plan.arrays.items())
