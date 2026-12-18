import pytest
from benchengine.histogram import Histogram
from benchengine.stats import batch_bounds, batch_means, mean_ci, steady_state, t_critical


def test_t_critical_is_exact_or_conservative():
    assert t_critical(9) == 2.262
    assert t_critical(35) == t_critical(30)        # between table rows: the larger value
    assert t_critical(1000) == t_critical(120) > 1.96
    with pytest.raises(ValueError):
        t_critical(0)


def test_mean_ci_known_values():
    r = mean_ci([10.0, 12.0, 14.0, 16.0])
    assert r["mean"] == 13.0
    assert r["stdev"] == pytest.approx(2.5819889)
    assert r["ci95"] == pytest.approx(3.182 * 2.5819889 / 2)
    assert mean_ci([5.0])["ci95"] is None and mean_ci([])["mean"] is None


def test_batches_partition_the_window():
    for n in range(0, 200):
        bounds = batch_bounds(n)
        if not bounds:
            assert n < 4
            continue
        assert bounds[0][0] == 0 and bounds[-1][1] == n
        assert all(a[1] == b[0] for a, b in zip(bounds, bounds[1:], strict=False))
        assert all(hi - lo >= 2 for lo, hi in bounds)


def test_batch_means_of_a_flat_series():
    hists = []
    for _ in range(60):
        h = Histogram()
        for v in (1000, 2000, 3000, 4000):
            h.record(v)
        hists.append(h)
    out = batch_means([100] * 60, hists)
    assert out["batches"] == 10
    assert out["throughput_ops_s"]["mean"] == 100 and out["throughput_ops_s"]["stdev"] == 0
    assert out["p95_ms"]["mean"] == pytest.approx(4.0)


def test_steady_state_drift():
    assert steady_state([100] * 10)["drift"] == 0
    rising = steady_state([50] * 10 + [150] * 10)
    assert rising["drift"] == pytest.approx(1.0)
    assert steady_state([1, 2])["drift"] is None
