import time

import pytest
from benchengine.access import Sampler
from benchengine.client import ABORTED, ERROR, OK, Client, IdBlock, Recorder
from benchengine.workloads import OPERATIONS, READ, WORKLOADS

from conftest import MemoryStore


def make_client(store, model, workload: str, gid: int = 0, clients: int = 1, max_attempts: int = 5) -> Client:
    return Client(store, Sampler(model, 1, gid), WORKLOADS[workload],
                  order_ids=IdBlock(store.n_orders + 1000, gid, clients),
                  ledger_ids=IdBlock(10**9, gid, clients), max_attempts=max_attempts, rng_seed=gid)


def drive(client: Client, seconds: float = 0.4, warmup: float = 0.1) -> Recorder:
    rec = Recorder()
    t0 = time.monotonic_ns()
    client.run(rec, t0, t0 + int(warmup * 1e9), t0 + int(seconds * 1e9), lambda: False)
    return rec


def test_id_blocks_are_disjoint():
    blocks = [IdBlock(100, i, 4) for i in range(4)]
    ids = [b.take() for _ in range(50) for b in blocks]
    assert len(set(ids)) == len(ids) and min(ids) == 101


@pytest.mark.parametrize("workload", list(WORKLOADS))
def test_workloads_keep_every_invariant(model, workload):
    store = MemoryStore(model, initial_stock=5000)
    clients = [make_client(store, model, workload, gid=i, clients=3) for i in range(3)]
    recs = [drive(c, 0.3, 0.05) for c in clients]
    total = Recorder()
    for r in recs:
        total.merge(r)
    m = total.measure
    assert sum(s.ok for s in m.ops.values()) > 100
    assert sum(s.errors for s in m.ops.values()) == 0
    assert store.invariant_violations() == []
    for name, s in m.ops.items():
        assert name in WORKLOADS[workload].operations
        if name in ("product_view", "user_view", "order_view", "cart_view"):
            assert s.not_found == 0, name


def test_realised_mix_is_close_to_the_specification(model):
    store = MemoryStore(model)
    rec = drive(make_client(store, model, "W1"), 0.6, 0.0)
    ops = {n: s.ok for n, s in rec.measure.ops.items()}
    total = sum(ops.values())
    reads = sum(v for n, v in ops.items() if OPERATIONS[n].kind == READ) / total
    assert abs(reads - 0.95) < 0.02


def test_order_pipeline_advances_to_delivered(model):
    store = MemoryStore(model)
    rec = drive(make_client(store, model, "W2"), 0.5, 0.0)
    statuses = {o["status"] for o in store.orders.values()}
    assert "delivered" in statuses and statuses <= {"pending", "paid", "shipped", "delivered"}
    # Status updates fall back to new orders only while the client has nothing in flight.
    total = sum(s.ok for s in rec.measure.ops.values())
    assert rec.measure.ops["place_order"].fallbacks < 0.05 * total


def test_carts_fill_and_get_submitted(model):
    store = MemoryStore(model)
    drive(make_client(store, model, "W3"), 0.5, 0.0)
    statuses = [o["status"] for o in store.orders.values()]
    assert statuses.count("cart") <= 1                         # one open cart per client at most
    assert any(s != "cart" for s in statuses)
    assert any(o["item_count"] > 1 for o in store.orders.values())


def test_transient_errors_are_retried_and_counted(model):
    store = MemoryStore(model)
    client = make_client(store, model, "W1")
    rec = Recorder()
    store.failures = ["deadlock", "write_conflict"]
    prep = client.prepare("product_view")
    events: list[str] = []
    outcome, rows, found, kind = client.execute(prep, time.monotonic_ns() + 10**10, events, rec)
    assert (outcome, rows, found, kind) == (OK, 1, True, None)
    assert events == ["deadlock", "write_conflict"]


def test_attempts_are_bounded_and_fatal_errors_are_not_retried(model):
    store = MemoryStore(model)
    client = make_client(store, model, "W1", max_attempts=3)
    rec = Recorder()
    store.failures = ["deadlock"] * 5
    events: list[str] = []
    outcome, *_, kind = client.execute(client.prepare("product_view"), time.monotonic_ns() + 10**10, events, rec)
    assert (outcome, kind, len(events)) == (ERROR, "deadlock", 3)
    store.failures = ["constraint", "deadlock"]
    events.clear()
    outcome, *_, kind = client.execute(client.prepare("product_view"), time.monotonic_ns() + 10**10, events, rec)
    assert (outcome, kind, events) == (ERROR, "constraint", ["constraint"])
    assert rec.error_samples["deadlock"]


def test_out_of_stock_is_a_business_abort(model):
    store = MemoryStore(model, initial_stock=0)
    client = make_client(store, model, "W5")
    rec = Recorder()
    outcome, *_ = client.execute(client.prepare("checkout"), time.monotonic_ns() + 10**10, [], rec)
    assert outcome == ABORTED
    assert store.orders == {} and store.invariant_violations() == []


def test_measurement_accounting(model):
    store = MemoryStore(model)
    rec = drive(make_client(store, model, "W1"), 1.2, 0.5)
    measured = sum(s.ok for s in rec.measure.ops.values())
    per_second = sum(sec.ok for idx, sec in rec.seconds.items())
    warm = sum(s.ok for s in rec.warmup.ops.values())
    assert measured > 0 and warm > 0
    assert per_second == measured + warm
    assert set(rec.seconds) <= {0, 1}
    assert sum(s.hist.count for s in rec.measure.ops.values()) == measured
