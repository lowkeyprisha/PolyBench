"""Plan summaries on plans shaped like the engines' real output for the W2 history query."""

from benchengine.explain import representative, summarize_mongo, summarize_mysql, summarize_postgres
from polybench_common.domain import DATASET_END_MS


def _pg_scan(part: int) -> dict:
    return {"Node Type": "Index Scan", "Parent Relationship": "Member", "Scan Direction": "Forward",
            "Index Name": f"orders_p2025_{part:02d}_user_id_status_created_at_idx",
            "Relation Name": f"orders_p2025_{part:02d}", "Alias": f"orders_{part}",
            "Plan Rows": 2, "Actual Rows": 2, "Actual Loops": 1, "Rows Removed by Filter": 0}


PG_OPTIMIZED = [{
    "Plan": {
        "Node Type": "Limit", "Total Cost": 25.1, "Plan Rows": 6, "Actual Rows": 6, "Actual Loops": 1,
        "Shared Hit Blocks": 14, "Shared Read Blocks": 0,
        "Plans": [{"Node Type": "Append", "Parent Relationship": "Outer", "Subplans Removed": 23,
                   "Actual Rows": 6, "Actual Loops": 1, "Plans": [_pg_scan(12), _pg_scan(11), _pg_scan(10)]}],
    },
    "Planning Time": 0.512, "Execution Time": 0.071,
}]

PG_BASELINE = [{
    "Plan": {
        "Node Type": "Limit", "Total Cost": 2210.4, "Plan Rows": 20, "Actual Rows": 6, "Actual Loops": 1,
        "Shared Hit Blocks": 210, "Shared Read Blocks": 812,
        "Plans": [{"Node Type": "Sort", "Actual Rows": 6, "Actual Loops": 1,
                   "Plans": [{"Node Type": "Seq Scan", "Relation Name": "orders", "Alias": "orders",
                              "Actual Rows": 6, "Actual Loops": 1, "Rows Removed by Filter": 99_994}]}],
    },
    "Planning Time": 0.2, "Execution Time": 14.9,
}]


def test_postgres_partition_pruned_index_scan():
    s = summarize_postgres(PG_OPTIMIZED)
    assert s["partitions"] == ["orders_p2025_10", "orders_p2025_11", "orders_p2025_12"]
    assert s["partitions_scanned"] == 3 and s["subplans_removed"] == 23
    assert s["scan_types"] == ["Index Scan"] and not s["full_scan"]
    assert s["rows_examined"] == 6 and s["rows_returned"] == 6
    assert s["execution_ms"] == 0.071 and s["shared_read_blocks"] == 0
    assert s["access_path"].startswith(
        "Limit → Append [3× Index Scan using <partition>_user_id_status_created_at_idx on ")
    assert "orders_p2025_12, orders_p2025_11, orders_p2025_10" in s["access_path"]


def test_postgres_baseline_sequential_scan():
    s = summarize_postgres(PG_BASELINE)
    assert s["full_scan"] and s["partitions"] == [] and s["partitions_scanned"] is None
    assert s["rows_examined"] == 100_000
    assert s["access_path"] == "Limit → Sort → Seq Scan on orders"


def test_postgres_estimate_only_plan():
    plan = [{"Plan": {"Node Type": "ModifyTable", "Total Cost": 8.4, "Plan Rows": 0,
                      "Plans": [{"Node Type": "Index Scan", "Index Name": "products_pkey",
                                 "Relation Name": "products", "Plan Rows": 1}]}}]
    s = summarize_postgres(plan)
    assert not s["analyzed"] and s["rows_examined"] is None and s["indexes"] == ["products_pkey"]


MYSQL_TREE_OPTIMIZED = (
    "-> Limit: 20 row(s)  (cost=7.06 rows=6) (actual time=0.0412..0.0475 rows=6 loops=1)\n"
    "    -> Index range scan on orders using idx_orders_user_status_created over (user_id = 17 AND "
    "status = 'delivered' AND '2025-10-01 00:00:00.000' <= created_at < '2026-01-01 00:00:00.000'), "
    "with index condition: ((orders.status = 'delivered') and (orders.user_id = 17))  "
    "(cost=7.06 rows=6) (actual time=0.0405..0.0462 rows=6 loops=1)\n")
MYSQL_JSON_OPTIMIZED = {"query_block": {"select_id": 1, "table": {
    "table_name": "orders", "partitions": ["p2025_10", "p2025_11", "p2025_12"], "access_type": "range",
    "key": "idx_orders_user_status_created", "rows_examined_per_scan": 6}}}

MYSQL_TREE_BASELINE = (
    "-> Limit: 20 row(s)  (cost=10123 rows=20) (actual time=31.2..31.2 rows=6 loops=1)\n"
    "    -> Sort: orders.created_at DESC, limit input to 20 row(s) per chunk  (cost=10123 rows=99600) "
    "(actual time=31.2..31.2 rows=6 loops=1)\n"
    "        -> Filter: ((orders.status = 'delivered') and (orders.user_id = 17))  (cost=10123 rows=99600) "
    "(actual time=2.1..31.1 rows=6 loops=1)\n"
    "            -> Table scan on orders  (cost=10123 rows=99600) (actual time=0.06..24.9 rows=100000 loops=1)\n")
MYSQL_JSON_BASELINE = {"query_block": {"select_id": 1, "ordering_operation": {"using_filesort": True, "table": {
    "table_name": "orders", "access_type": "ALL", "rows_examined_per_scan": 99600}}}}


def test_mysql_range_scan_on_three_partitions():
    s = summarize_mysql(MYSQL_TREE_OPTIMIZED, MYSQL_JSON_OPTIMIZED)
    assert s["partitions"] == ["p2025_10", "p2025_11", "p2025_12"] and s["partitions_scanned"] == 3
    assert s["access_types"] == ["range"] and s["indexes"] == ["idx_orders_user_status_created"]
    assert s["access_path"] == "Limit: 20 row(s) → Index range scan on orders using idx_orders_user_status_created"
    assert s["rows_examined"] == 6 and s["rows_returned"] == 6 and s["execution_ms"] == 0.0475
    assert not s["full_scan"]


def test_mysql_table_scan_with_filesort():
    s = summarize_mysql(MYSQL_TREE_BASELINE, MYSQL_JSON_BASELINE)
    assert s["full_scan"] and s["access_types"] == ["ALL"]
    assert s["access_path"] == "Limit: 20 row(s) → Sort → Filter → Table scan on orders"
    assert s["rows_examined"] == 100_000 and s["execution_ms"] == 31.2


def test_mysql_estimate_only():
    s = summarize_mysql(None, MYSQL_JSON_OPTIMIZED)
    assert not s["analyzed"] and s["estimated_rows"] == 6
    assert s["access_path"] == "range on orders using idx_orders_user_status_created"


def test_mongo_classic_and_sbe_layouts():
    stage = {"stage": "LIMIT", "inputStage": {"stage": "FETCH", "inputStage": {
        "stage": "IXSCAN", "indexName": "idx_orders_user_status_created"}}}
    stats = {"nReturned": 6, "executionTimeMillis": 0, "totalKeysExamined": 6, "totalDocsExamined": 6}
    for winning in (stage, {"queryPlan": stage, "slotBasedPlan": {"stages": "..."}}):
        s = summarize_mongo({"queryPlanner": {"namespace": "polybench.orders", "winningPlan": winning},
                             "executionStats": stats})
        assert s["access_path"] == "LIMIT → FETCH → IXSCAN(idx_orders_user_status_created)"
        assert s["relations"] == ["orders"] and s["rows_examined"] == 6 and s["keys_examined"] == 6
        assert not s["full_scan"]
    s = summarize_mongo({"queryPlanner": {"winningPlan": {"stage": "SORT", "inputStage": {"stage": "COLLSCAN"}}}})
    assert s["full_scan"] and not s["analyzed"]
    assert summarize_mongo({"queryPlanner": {"winningPlan": {"stage": "EXPRESS_IXSCAN"}}})["scan_types"] == [
        "EXPRESS_IXSCAN"]


def test_representative_parameters_point_at_real_rows(spec, model):
    p = representative(model)
    assert 1 <= p["product_id"] <= spec.products
    assert p["user_id"] == int(model.user_ids[0])
    assert p["order_id"] == spec.orders
    assert p["from_ms"] < p["to_ms"] == DATASET_END_MS
    assert p["now_ms"] >= DATASET_END_MS
