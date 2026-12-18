from collections import Counter

import pytest
from benchengine.explain import PLAN_STATEMENTS, statements_for
from benchengine.stores.mysql import SQL as MYSQL_SQL
from benchengine.stores.postgres import SQL as PG_SQL
from benchengine.workloads import OPERATIONS, READ, TXN, WORKLOADS, MixPicker, Workload, parse_workloads


@pytest.mark.parametrize("name, reads, writes", [("W1", 95, 5), ("W2", 80, 20), ("W3", 50, 50), ("W4", 20, 80)])
def test_read_write_ratios_match_the_specification(name, reads, writes):
    w = WORKLOADS[name]
    assert (w.read_percent, w.write_percent) == (reads, writes)


def test_w5_is_entirely_transactional():
    w = WORKLOADS["W5"]
    assert w.transactional_percent == 100 and w.ratio_label == "100% transactional"
    assert w.sells_stock and all(OPERATIONS[op].kind == TXN for op, _ in w.mix)


def test_w2_is_dominated_by_the_range_query():
    assert dict(WORKLOADS["W2"].mix)["order_history"] == 80


def test_mix_picker_realises_the_weights_exactly():
    for w in WORKLOADS.values():
        picker = MixPicker(w)
        assert Counter(picker(r) for r in range(100)) == Counter(dict(w.mix))


def test_fallbacks_keep_the_read_write_ratio():
    for w in WORKLOADS.values():
        for op, fb in w.fallbacks.items():
            assert (OPERATIONS[op].kind == READ) == (OPERATIONS[fb].kind == READ)
    with pytest.raises(ValueError):
        Workload("X", "t", "s", (("product_view", 50), ("place_order", 50)), fallbacks={"product_view": "place_order"})
    with pytest.raises(ValueError):
        Workload("X", "t", "s", (("product_view", 99),))


def test_every_operation_has_plan_statements_on_both_sql_engines():
    for op in OPERATIONS:
        assert op in PLAN_STATEMENTS
        for key, _ in PLAN_STATEMENTS[op]:
            assert key in PG_SQL and key in MYSQL_SQL
    assert ("order_history", True) in statements_for(WORKLOADS["W2"])
    assert all(not analyze for key, analyze in statements_for(WORKLOADS["W5"]))


def test_parse_workloads():
    assert parse_workloads("all") == list(WORKLOADS)
    assert parse_workloads("w2, W5 w2") == ["W2", "W5"]
    with pytest.raises(ValueError):
        parse_workloads("W9")
