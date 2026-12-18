"""Driver connections with the session settings every PolyBench client relies on.

Sessions are pinned to UTC on every engine so timestamps cross the wire unchanged:
PostgreSQL TIMESTAMPTZ(3) and MySQL DATETIME(3) hold the same UTC wall-clock value
MongoDB stores as a BSON date.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .settings import MongoSettings, MySQLSettings, PostgresSettings, Settings

if TYPE_CHECKING:
    import psycopg
    import pymongo
    import pymysql

CONNECT_TIMEOUT_S = 10


def pg_connect(s: PostgresSettings, *, autocommit: bool = False,
               application_name: str = "polybench", **kwargs: Any) -> psycopg.Connection:
    import psycopg

    conn = psycopg.connect(**s.connect_kwargs(), autocommit=autocommit, application_name=application_name,
                           connect_timeout=CONNECT_TIMEOUT_S, options="-c TimeZone=UTC", **kwargs)
    return conn


def mysql_connect(s: MySQLSettings, *, local_infile: bool = False, autocommit: bool = False,
                  **kwargs: Any) -> pymysql.Connection:
    import pymysql

    return pymysql.connect(
        host=s.host, port=s.port, user=s.user, password=s.password, database=s.database,
        charset="utf8mb4", local_infile=local_infile, autocommit=autocommit,
        connect_timeout=CONNECT_TIMEOUT_S, init_command="SET time_zone = '+00:00'", **kwargs,
    )


def mongo_client(s: MongoSettings, **kwargs: Any) -> pymongo.MongoClient:
    from pymongo import MongoClient

    options: dict[str, Any] = {"appname": "polybench", "serverSelectionTimeoutMS": CONNECT_TIMEOUT_S * 1000,
                               "tz_aware": True}
    options.update(kwargs)
    return MongoClient(s.uri(), **options)


def server_version(engine: str, settings: Settings) -> str:
    """The exact server version string, recorded with every result."""
    if engine == "postgres":
        with pg_connect(settings.postgres, autocommit=True) as conn:
            return str(conn.execute("SHOW server_version").fetchone()[0])
    if engine == "mysql":
        conn = mysql_connect(settings.mysql, autocommit=True)
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT VERSION()")
                return str(cur.fetchone()[0])
        finally:
            conn.close()
    if engine == "mongo":
        with mongo_client(settings.mongo) as client:
            return str(client.server_info()["version"])
    raise ValueError(f"unknown engine {engine!r}")
