"""Read and write polybench_meta, the per-engine record of what a database holds.

infra/schemas creates it (schema_version, profile, schema_state); the data generator
adds the dataset identity; every benchmark run reads it back and stores it with its
results, so a result can always be traced to the exact physical design and dataset.

schema_state moves pre_load -> loading -> loaded -> ready:
  pre_load  set by `schema.sh reset`: empty tables, no secondary indexes
  loading   set by the loader before the first row; left behind if a load fails
  loaded    set by the loader after the last row and the checks pass
  ready     set by `schema.sh finalize`: indexes built, statistics fresh, flushed
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime

from .clients import mongo_client, mysql_connect, pg_connect
from .settings import Settings

STATE_PRE_LOAD = "pre_load"
STATE_LOADING = "loading"
STATE_LOADED = "loaded"
STATE_READY = "ready"

MAJORITY = {"w": "majority", "wtimeout": 60_000}


def read_meta(engine: str, settings: Settings) -> dict[str, str]:
    """All polybench_meta entries; empty when no PolyBench schema exists."""
    if engine == "postgres":
        import psycopg

        with pg_connect(settings.postgres, autocommit=True) as conn:
            try:
                rows = conn.execute("SELECT meta_key, meta_value FROM polybench_meta").fetchall()
            except psycopg.errors.UndefinedTable:
                return {}
        return {k: v for k, v in rows}
    if engine == "mysql":
        import pymysql

        conn = mysql_connect(settings.mysql, autocommit=True)
        try:
            with conn.cursor() as cur:
                try:
                    cur.execute("SELECT meta_key, meta_value FROM polybench_meta")
                except pymysql.err.ProgrammingError as exc:
                    if exc.args and exc.args[0] == 1146:  # ER_NO_SUCH_TABLE
                        return {}
                    raise
                return {k: v for k, v in cur.fetchall()}
        finally:
            conn.close()
    if engine == "mongo":
        with mongo_client(settings.mongo) as client:
            coll = client[settings.mongo.database]["polybench_meta"]
            return {str(doc["_id"]): str(doc["value"]) for doc in coll.find()}
    raise ValueError(f"unknown engine {engine!r}")


def write_meta(engine: str, settings: Settings, values: Mapping[str, str]) -> None:
    """Upserts entries (all in one transaction on the SQL engines)."""
    items = [(str(k), str(v)) for k, v in values.items()]
    if not items:
        return
    if engine == "postgres":
        with pg_connect(settings.postgres) as conn:
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO polybench_meta (meta_key, meta_value) VALUES (%s, %s) "
                    "ON CONFLICT (meta_key) DO UPDATE SET meta_value = EXCLUDED.meta_value, updated_at = now()",
                    items,
                )
            conn.commit()
        return
    if engine == "mysql":
        conn = mysql_connect(settings.mysql)
        try:
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO polybench_meta (meta_key, meta_value) VALUES (%s, %s) AS new "
                    "ON DUPLICATE KEY UPDATE meta_value = new.meta_value",
                    items,
                )
            conn.commit()
        finally:
            conn.close()
        return
    if engine == "mongo":
        from pymongo import UpdateOne
        from pymongo.write_concern import WriteConcern

        now = datetime.now(UTC)
        with mongo_client(settings.mongo) as client:
            coll = client[settings.mongo.database].get_collection(
                "polybench_meta", write_concern=WriteConcern(**MAJORITY))
            coll.bulk_write([UpdateOne({"_id": k}, {"$set": {"value": v, "updated_at": now}}, upsert=True)
                             for k, v in items])
        return
    raise ValueError(f"unknown engine {engine!r}")
