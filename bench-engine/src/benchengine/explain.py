"""Query-plan capture for the statements a workload runs.

After each run's measurement window (never before: it would warm a cold cache),
every distinct statement of the workload is explained on a fresh connection with
the same representative parameters on every engine and profile:

  PostgreSQL  EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) for reads;
              EXPLAIN (FORMAT JSON) for UPDATEs (estimated: ANALYZE would execute them)
  MySQL       EXPLAIN ANALYZE (executed, TREE text) + EXPLAIN FORMAT=JSON (partitions,
              access type) for reads; EXPLAIN FORMAT=JSON for UPDATEs
  MongoDB     explain with verbosity "executionStats" for reads, "queryPlanner" for
              updates (explain never applies a write)

Representative parameters: the most popular product and user, the newest dataset
order, and the most active user's 'delivered' orders in the last three months of
the dataset, so plans are comparable between engines, profiles and runs.

Each plan is stored raw and summarised into engine-neutral fields: the access path,
scan types, indexes, partitions touched, rows/documents examined and returned,
and execution time; `full_scan` flags a sequential/table/collection scan.
"""

from __future__ import annotations

import json
import logging
import re
import time
from collections import Counter
from typing import Any

from datagen.timeline import order_times
from polybench_common.domain import DATASET_END_MS
from polybench_common.settings import Settings

from .access import _HISTORY_WINDOWS, HISTORY_LIMIT, AccessModel
from .stores.base import naive_utc_datetime, utc_datetime
from .workloads import Workload

log = logging.getLogger("benchengine.explain")

# operation -> [(statement key, analyze)]; inserts have no plan worth showing.
PLAN_STATEMENTS: dict[str, list[tuple[str, bool]]] = {
    "product_view": [("product_view", True)],
    "user_view": [("user_view", True)],
    "order_view": [("order_view", True)],
    "cart_view": [("order_view", True)],
    "order_history": [("order_history", True)],
    "product_price_update": [("product_price_update", False)],
    "order_status_update": [("order_status_update", False)],
    "cart_update": [("cart_add_order", False)],
    "stock_receipt": [("stock_increment", False)],
    "checkout": [("stock_decrement", False)],
    "place_order": [],
}

HISTORY_STATUS = "delivered"


def statements_for(workload: Workload) -> list[tuple[str, bool]]:
    seen: dict[str, bool] = {}
    for op in workload.operations:
        for key, analyze in PLAN_STATEMENTS[op]:
            seen.setdefault(key, analyze)
    return list(seen.items())


def representative(model: AccessModel) -> dict[str, int]:
    spec = model.spec
    k = spec.orders - 1
    lo, hi = _HISTORY_WINDOWS[-1]
    return {
        "product_id": int(model.permutation.index(0)) + 1,
        "user_id": int(model.user_ids[0]),
        "order_id": k + 1,
        "order_created_ms": int(order_times(spec.seed, [k], spec.orders)[0]),
        "from_ms": lo, "to_ms": hi,
        "now_ms": DATASET_END_MS,
    }


def _sql_params(key: str, p: dict[str, int], ts) -> tuple:
    return {
        "product_view": (p["product_id"],),
        "user_view": (p["user_id"],),
        "order_view": (p["order_id"], ts(p["order_created_ms"])),
        "order_history": (p["user_id"], HISTORY_STATUS, ts(p["from_ms"]), ts(p["to_ms"]), HISTORY_LIMIT),
        "product_price_update": (999, ts(p["now_ms"]), p["product_id"]),
        "order_status_update": ("shipped", ts(p["now_ms"]), p["order_id"], ts(p["order_created_ms"])),
        "cart_add_order": (100, ts(p["now_ms"]), p["order_id"], ts(p["order_created_ms"])),
        "stock_increment": (10, ts(p["now_ms"]), p["product_id"]),
        "stock_decrement": (1, ts(p["now_ms"]), p["product_id"], 1),
    }[key]


def _mongo_command(key: str, p: dict[str, int]) -> tuple[dict[str, Any], str]:
    from .stores.mongo import HISTORY_PROJECTION, history_filter

    now = utc_datetime(p["now_ms"])
    reads = {
        "product_view": {"find": "products", "filter": {"_id": p["product_id"]}, "limit": 1, "singleBatch": True},
        "user_view": {"find": "users", "filter": {"_id": p["user_id"]}, "limit": 1, "singleBatch": True},
        "order_view": {"find": "orders", "filter": {"_id": p["order_id"]}, "limit": 1, "singleBatch": True},
        "order_history": {"find": "orders",
                          "filter": history_filter(p["user_id"], HISTORY_STATUS, p["from_ms"], p["to_ms"]),
                          "projection": HISTORY_PROJECTION, "sort": {"created_at": -1}, "limit": HISTORY_LIMIT},
    }
    if key in reads:
        return reads[key], "executionStats"
    updates = {
        "product_price_update": ("products", {"_id": p["product_id"]},
                                 {"$set": {"price_cents": 999, "updated_at": now}}),
        "order_status_update": ("orders", {"_id": p["order_id"]}, {"$set": {"status": "shipped", "updated_at": now}}),
        "cart_add_order": ("orders", {"_id": p["order_id"], "status": "cart"},
                           {"$inc": {"item_count": 1, "total_cents": 100}, "$set": {"updated_at": now}}),
        "stock_increment": ("products", {"_id": p["product_id"]}, {"$inc": {"stock": 10}, "$set": {"updated_at": now}}),
        "stock_decrement": ("products", {"_id": p["product_id"], "stock": {"$gte": 1}},
                            {"$inc": {"stock": -1}, "$set": {"updated_at": now}}),
    }
    coll, q, u = updates[key]
    return {"update": coll, "updates": [{"q": q, "u": u}]}, "queryPlanner"


# ---- summarisers ----------------------------------------------------------------------------
_PARTITION = re.compile(r"^(orders_)?p(\d{4}_\d{2}|_history|_future)$")


def _pg_label(n: dict[str, Any]) -> str:
    label = n["Node Type"]
    if n.get("Index Name"):
        label += f" using {n['Index Name']}"
    if n.get("Relation Name"):
        label += f" on {n['Relation Name']}"
    return label


def _compact(names: list[str]) -> str:
    return ", ".join(names) if len(names) <= 4 else f"{', '.join(names[:2])}, ... {names[-1]} ({len(names)})"


def _pg_index_family(n: dict[str, Any]) -> str | None:
    """Partition indexes are named <partition>_<columns>_idx: one family per parent index."""
    name, rel = n.get("Index Name"), n.get("Relation Name")
    if name and rel and _PARTITION.match(rel) and name.startswith(rel + "_"):
        return "<partition>" + name[len(rel):]
    return name


def _pg_path(n: dict[str, Any]) -> str:
    kids = n.get("Plans") or []
    if not kids:
        return _pg_label(n)
    if len(kids) == 1:
        return f"{_pg_label(n)} → {_pg_path(kids[0])}"
    if all(not k.get("Plans") for k in kids):
        kinds = Counter((k["Node Type"], _pg_index_family(k)) for k in kids)
        what = "; ".join(f"{c}× {t}{' using ' + i if i else ''}" for (t, i), c in kinds.items())
        rels = [k.get("Relation Name") for k in kids if k.get("Relation Name")]
        return f"{_pg_label(n)} [{what} on {_compact(rels)}]"
    return f"{_pg_label(n)} ({' | '.join(_pg_path(k) for k in kids)})"


def _pg_nodes(n: dict[str, Any]):
    yield n
    for k in n.get("Plans") or []:
        yield from _pg_nodes(k)


def summarize_postgres(raw: Any) -> dict[str, Any]:
    root = raw[0] if isinstance(raw, list) else raw
    plan = root["Plan"]
    nodes = list(_pg_nodes(plan))
    scans = [n for n in nodes if "Scan" in n["Node Type"]]
    relations = sorted({n["Relation Name"] for n in scans if n.get("Relation Name")})
    partitions = [r for r in relations if _PARTITION.match(r)]
    analyzed = "Actual Rows" in plan
    examined = None
    if analyzed:
        examined = sum(int((n.get("Actual Rows", 0) + n.get("Rows Removed by Filter", 0)
                            + n.get("Rows Removed by Index Recheck", 0)) * n.get("Actual Loops", 1)) for n in scans)
    return {
        "access_path": _pg_path(plan),
        "scan_types": sorted({n["Node Type"] for n in scans}),
        "indexes": sorted({n["Index Name"] for n in scans if n.get("Index Name")}),
        "relations": relations,
        "partitions": partitions,
        "partitions_scanned": len(partitions) if partitions else None,
        "subplans_removed": sum(int(n.get("Subplans Removed", 0)) for n in nodes) or None,
        "full_scan": any(n["Node Type"] in ("Seq Scan", "Parallel Seq Scan") for n in scans),
        "rows_examined": examined,
        "rows_returned": int(plan["Actual Rows"] * plan.get("Actual Loops", 1)) if analyzed else None,
        "estimated_rows": plan.get("Plan Rows"),
        "estimated_cost": plan.get("Total Cost"),
        "execution_ms": root.get("Execution Time"),
        "planning_ms": root.get("Planning Time"),
        "shared_hit_blocks": plan.get("Shared Hit Blocks"),
        "shared_read_blocks": plan.get("Shared Read Blocks"),
        "analyzed": analyzed,
    }


_MYSQL_LINE = re.compile(r"^(?P<indent>\s*)-> (?P<text>.*)$")
_MYSQL_ACTUAL = re.compile(r"\(actual time=(?P<first>[\d.]+)\.\.(?P<last>[\d.]+) rows=(?P<rows>[\d.e+]+) "
                           r"loops=(?P<loops>\d+)\)")
_MYSQL_SCAN = re.compile(r"(Table scan|Index scan|Index range scan|Index lookup|Single-row index lookup|"
                         r"Covering index (range )?scan|Covering index lookup|Full-text|Index skip scan)", re.I)


def _mysql_label(text: str) -> str:
    label = re.split(r"\s+\(cost=|\s+\(actual |\s+\(rows=", text)[0]
    label = re.sub(r" over \(.*", "", label)
    label = re.sub(r", with index condition.*", "", label)
    label = re.sub(r"^(Filter|Sort|Nested loop inner join|Inner hash join): .*", r"\1", label)
    return label.strip()


def _mysql_tables(node: Any, out: list[dict[str, Any]]) -> None:
    if isinstance(node, dict):
        if "table_name" in node and ("access_type" in node or "partitions" in node):
            out.append(node)
        for v in node.values():
            _mysql_tables(v, out)
    elif isinstance(node, list):
        for v in node:
            _mysql_tables(v, out)


def summarize_mysql(tree: str | None, plan_json: Any) -> dict[str, Any]:
    tables: list[dict[str, Any]] = []
    _mysql_tables(plan_json, tables)
    partitions = sorted({p for t in tables for p in (t.get("partitions") or [])})
    access = sorted({str(t.get("access_type")) for t in tables if t.get("access_type")})
    keys = sorted({str(t.get("key")) for t in tables if t.get("key")})
    out: dict[str, Any] = {
        "access_types": access,
        "indexes": keys,
        "relations": sorted({str(t["table_name"]) for t in tables}),
        "partitions": partitions,
        "partitions_scanned": len(partitions) if partitions else None,
        "full_scan": "ALL" in access,
        "estimated_rows": sum(int(t.get("rows_examined_per_scan") or 0) for t in tables) or None,
        "analyzed": tree is not None,
    }
    if tree:
        labels, examined, scan_types = [], 0, set()
        root_actual = None
        for line in tree.splitlines():
            m = _MYSQL_LINE.match(line)
            if not m:
                continue
            text = m["text"]
            labels.append(_mysql_label(text))
            actual = _MYSQL_ACTUAL.search(text)
            if root_actual is None:
                root_actual = actual
            scan = _MYSQL_SCAN.search(text)
            if scan:
                scan_types.add(scan.group(1).lower())
                if actual:
                    examined += int(float(actual["rows"]) * int(actual["loops"]))
        out.update({
            "access_path": " → ".join(labels),
            "scan_types": sorted(scan_types),
            "full_scan": out["full_scan"] or "table scan" in scan_types,
            "rows_examined": examined,
            "rows_returned": int(float(root_actual["rows"]) * int(root_actual["loops"])) if root_actual else None,
            "execution_ms": float(root_actual["last"]) if root_actual else None,
        })
    else:
        out["access_path"] = " → ".join(f"{t.get('access_type')} on {t.get('table_name')}"
                                        + (f" using {t['key']}" if t.get("key") else "") for t in tables)
    return out


def _mongo_stages(stage: dict[str, Any] | None) -> list[dict[str, Any]]:
    out = []
    while stage:
        out.append(stage)
        if "inputStage" in stage:
            stage = stage["inputStage"]
        elif stage.get("inputStages"):
            stage = stage["inputStages"][0]
        else:
            stage = None
    return out


def summarize_mongo(raw: dict[str, Any]) -> dict[str, Any]:
    planner = raw.get("queryPlanner") or {}
    winning = planner.get("winningPlan") or {}
    if "queryPlan" in winning:  # slot-based execution engine layout
        winning = winning["queryPlan"]
    stages = _mongo_stages(winning)
    labels = [s["stage"] + (f"({s['indexName']})" if s.get("indexName") else "") for s in stages]
    stats = raw.get("executionStats")
    names = [s["stage"] for s in stages]
    return {
        "access_path": " → ".join(labels),
        "scan_types": sorted({n for n in names if "SCAN" in n or n in ("IDHACK", "EXPRESS_IXSCAN")}),
        "indexes": sorted({s["indexName"] for s in stages if s.get("indexName")}),
        "relations": [planner.get("namespace", "").split(".", 1)[-1]] if planner.get("namespace") else [],
        "partitions": [],
        "partitions_scanned": None,
        "full_scan": "COLLSCAN" in names,
        "rows_examined": stats.get("totalDocsExamined") if stats else None,
        "keys_examined": stats.get("totalKeysExamined") if stats else None,
        "rows_returned": stats.get("nReturned") if stats else None,
        "execution_ms": stats.get("executionTimeMillis") if stats else None,
        "analyzed": stats is not None,
    }


# ---- capture ----------------------------------------------------------------------------------
def capture(engine: str, settings: Settings, workload: Workload, model: AccessModel) -> list[dict[str, Any]]:
    params = representative(model)
    plans = []
    for key, analyze in statements_for(workload):
        t0 = time.perf_counter()
        entry: dict[str, Any] = {"statement": key, "analyze": analyze}
        try:
            if engine == "postgres":
                entry.update(_capture_pg(settings, key, analyze, params))
            elif engine == "mysql":
                entry.update(_capture_mysql(settings, key, analyze, params))
            else:
                entry.update(_capture_mongo(settings, key, params))
        except Exception as exc:
            log.warning("%s: could not explain %s: %s", engine, key, exc)
            entry["error"] = f"{type(exc).__name__}: {exc}"[:500]
        entry["capture_s"] = round(time.perf_counter() - t0, 3)
        plans.append(entry)
    return plans


def _capture_pg(settings: Settings, key: str, analyze: bool, p: dict[str, int]) -> dict[str, Any]:
    from polybench_common.clients import pg_connect

    from .stores.postgres import SQL

    sql = SQL[key]
    params = _sql_params(key, p, utc_datetime)
    prefix = "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " if analyze else "EXPLAIN (FORMAT JSON) "
    with pg_connect(settings.postgres, autocommit=True, application_name="polybench-explain") as conn:
        raw = conn.execute(prefix + sql, params).fetchone()[0]
    if isinstance(raw, str):
        raw = json.loads(raw)
    return {"query": sql, "params": params, "format": "postgres-json", "plan": raw, "summary": summarize_postgres(raw)}


def _capture_mysql(settings: Settings, key: str, analyze: bool, p: dict[str, int]) -> dict[str, Any]:
    from polybench_common.clients import mysql_connect

    from .stores.mysql import SQL

    sql = SQL[key]
    params = _sql_params(key, p, naive_utc_datetime)
    conn = mysql_connect(settings.mysql, autocommit=True)
    try:
        with conn.cursor() as cur:
            cur.execute("EXPLAIN FORMAT=JSON " + sql, params)
            plan_json = json.loads(cur.fetchone()[0])
            tree = None
            if analyze:
                cur.execute("EXPLAIN ANALYZE " + sql, params)
                tree = cur.fetchone()[0]
    finally:
        conn.close()
    return {"query": sql, "params": params, "format": "mysql-tree+json", "plan": {"tree": tree, "json": plan_json},
            "summary": summarize_mysql(tree, plan_json)}


def _capture_mongo(settings: Settings, key: str, p: dict[str, int]) -> dict[str, Any]:
    from polybench_common.clients import mongo_client

    command, verbosity = _mongo_command(key, p)
    with mongo_client(settings.mongo, appname="polybench-explain", maxPoolSize=1) as client:
        raw = client[settings.mongo.database].command("explain", command, verbosity=verbosity)
    raw = {k: v for k, v in raw.items() if k not in ("$clusterTime", "operationTime", "ok", "serverInfo")}
    return {"query": command, "params": None, "format": f"mongo-explain-{verbosity}", "plan": raw,
            "summary": summarize_mongo(raw)}
