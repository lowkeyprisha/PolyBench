import numpy as np
from benchengine.access import (
    _HISTORY_WINDOWS, HISTORY_STATUS_WEIGHTS, MAX_LINES, AccessModel, Sampler, now_ms,
)
from datagen.plan import Layout, build_plan
from datagen.timeline import order_times
from polybench_common.domain import DATASET_END_MS, DATASET_START_MS, PAYMENT_METHODS, month_starts_ms


def test_key_model_matches_the_generated_dataset(spec, model):
    plan = build_plan(spec, Layout.from_batch_rows(50_000))
    assert np.array_equal(np.asarray(model.user_ids), plan.id_of_rank)
    assert np.array_equal(model.prices, plan.product_price)


def test_cache_round_trip(tmp_path, spec, model):
    folder = AccessModel.prepare(spec, tmp_path)
    assert AccessModel.prepare(spec, tmp_path) == folder          # cached, not rebuilt
    loaded = AccessModel.load(spec, folder)
    assert np.array_equal(np.asarray(loaded.user_ids), np.asarray(model.user_ids))


def test_sampler_is_reproducible_per_stream(model):
    a, b, c = Sampler(model, 1, 7), Sampler(model, 1, 7), Sampler(model, 1, 8)
    seq = lambda s: [s.product_id() for _ in range(50)] + [s.user_id() for _ in range(50)]  # noqa: E731
    first = seq(a)
    assert first == seq(b)
    assert first != seq(c)


def test_keys_exist_and_orders_carry_their_partition_key(spec, model):
    s = Sampler(model, 3, 0)
    user_ids = set(np.asarray(model.user_ids).tolist())
    for _ in range(2000):
        assert 1 <= s.product_id() <= spec.products
        assert s.user_id() in user_ids
        oid, created = s.recent_order()
        assert 1 <= oid <= spec.orders
        assert created == int(order_times(spec.seed, [oid - 1], spec.orders)[0])
        assert DATASET_START_MS <= created < DATASET_END_MS


def test_skew_follows_the_dataset_law(model):
    """Shift n/1000: the top 1% of keys receive ln(1 + 10) / ln(1 + 1000) = 35% of picks."""
    s = Sampler(model, 5, 0)
    n = 100_000
    ranks = s.zipf_ranks(n, n // 1000, 400_000)
    top = (ranks < n // 100).mean()
    assert abs(top - np.log(11) / np.log(1001)) < 0.005
    assert ranks.min() >= 0 and ranks.max() < n


def test_recent_orders_are_biased_to_the_newest(model):
    s = Sampler(model, 9, 0)
    ids = np.array([s.recent_order()[0] for _ in range(20_000)])
    n = model.spec.orders
    assert (ids > n - n // 100).mean() > 0.3


def test_history_queries_use_aligned_three_month_windows(model):
    months = month_starts_ms()
    assert len(_HISTORY_WINDOWS) == 12 and _HISTORY_WINDOWS[-1][1] == DATASET_END_MS
    s = Sampler(model, 2, 0)
    seen = set()
    for _ in range(3000):
        uid, status, lo, hi = s.history_query()
        assert lo in months and hi in months and months.index(hi) - months.index(lo) == 3
        seen.add(status)
    assert seen == {st for st, _ in HISTORY_STATUS_WEIGHTS}


def test_new_order_parts(model):
    s = Sampler(model, 4, 0)
    for _ in range(500):
        n = s.item_count()
        assert 1 <= n <= MAX_LINES
        lines = s.lines(n)
        assert [x.line_no for x in lines] == list(range(1, n + 1))
        assert len({x.product_id for x in lines}) == n
        assert all(1 <= x.quantity <= 5 and x.unit_price_cents == model.prices[x.product_id - 1] for x in lines)
        assert s.payment_method() in PAYMENT_METHODS[1:]
        a = s.address()
        assert len(a.country) == 2 and len(a.currency) == 3 and 0 < len(a.postal_code) <= 12 and a.city
        assert 90 * 1000 // 100 <= s.new_price(1000) <= 110 * 1000 // 100
    assert now_ms() >= DATASET_END_MS
