"""MySQL: LOAD DATA LOCAL INFILE, MySQL's native bulk path.

The client streams a local file to the server over the protocol. Each chunk is
spooled to a file (in /dev/shm when available, so it never touches a disk) that
PyMySQL streams to the server.

LOCAL loads cannot be aborted mid-file, so MySQL downgrades data errors (a bad
value, a duplicate key) to warnings and skips or coerces the row. The loader
therefore treats any warning, and any difference between rows sent and rows
stored, as a failed load.
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

from polybench_common.clients import mysql_connect
from polybench_common.domain import COLUMNS
from polybench_common.settings import MySQLSettings

from ..chunks import Chunk
from .base import EngineLoader, LoadError, Stream

TABLES = ("users", "products", "orders", "order_items", "inventory_ledger")

# Columns that can be NULL arrive as an empty unquoted field (PostgreSQL's CSV NULL).
# With ESCAPED BY '' MySQL would read that as '' -> 0, so they go through a variable.
NULLABLE = {("inventory_ledger", "order_id")}


def load_statement(table: str) -> str:
    targets, sets = [], []
    for col in COLUMNS[table]:
        if (table, col) in NULLABLE:
            targets.append(f"@{col}")
            sets.append(f"{col} = NULLIF(@{col}, '')")
        else:
            targets.append(col)
    sql = (f"LOAD DATA LOCAL INFILE %s INTO TABLE {table} CHARACTER SET utf8mb4 "
           "FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '\"' ESCAPED BY '' "
           "LINES TERMINATED BY '\\n' "
           f"({', '.join(targets)})")
    return sql + (f" SET {', '.join(sets)}" if sets else "")


def spool_directory() -> Path:
    shm = Path("/dev/shm")
    if shm.is_dir() and os.access(shm, os.W_OK):
        return shm
    return Path(tempfile.gettempdir())


class MySQLStream(Stream):
    def __init__(self, settings: MySQLSettings, stream_no: int, spool: Path):
        self.conn = mysql_connect(settings, local_infile=True)
        self.path = spool / f"polybench-load-{os.getpid()}-{stream_no}.csv"

    def load(self, chunk: Chunk) -> None:
        with self.conn.cursor() as cur:
            for part in chunk.parts:
                self.path.write_bytes(part.payload)
                cur.execute(load_statement(part.target), (str(self.path),))
                stored, warning_count = cur.rowcount, cur.warning_count
                if stored != part.rows or warning_count:
                    cur.execute("SHOW WARNINGS LIMIT 5")
                    warnings = "; ".join(f"{level} {code}: {msg}" for level, code, msg in cur.fetchall())
                    self.conn.rollback()
                    raise LoadError(f"mysql: LOAD DATA {part.target} stored {stored} of {part.rows} rows,"
                                    f" {warning_count} warnings: {warnings or 'none'}")
        self.conn.commit()

    def close(self) -> None:
        try:
            self.path.unlink(missing_ok=True)
        finally:
            self.conn.close()


class MySQLLoader(EngineLoader):
    engine = "mysql"
    fmt = "csv"
    method = "LOAD DATA LOCAL INFILE"

    def __init__(self, settings: MySQLSettings, spool: Path | None = None):
        self.settings = settings
        self.spool = spool or spool_directory()

    def open_stream(self, stream_no: int) -> Stream:
        return MySQLStream(self.settings, stream_no, self.spool)

    def nonempty_tables(self) -> list[str]:
        conn = mysql_connect(self.settings, autocommit=True)
        try:
            out = []
            with conn.cursor() as cur:
                for t in TABLES:
                    cur.execute(f"SELECT EXISTS (SELECT 1 FROM {t})")
                    if cur.fetchone()[0]:
                        out.append(t)
            return out
        finally:
            conn.close()
