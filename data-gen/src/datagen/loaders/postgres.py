"""PostgreSQL: COPY ... FROM STDIN (FORMAT csv), streamed over the wire protocol.

COPY is PostgreSQL's native bulk path: rows are parsed server-side in batches with
no per-row statement overhead. FREEZE is not used: it needs the table to be created
or truncated in the same transaction, and finalize's VACUUM sets the visibility
map instead, before any benchmark run.
"""

from __future__ import annotations

from polybench_common.clients import pg_connect
from polybench_common.domain import COLUMNS
from polybench_common.settings import PostgresSettings

from ..chunks import Chunk
from .base import EngineLoader, LoadError, Stream

TABLES = ("users", "products", "orders", "order_items", "inventory_ledger")


def copy_statement(table: str) -> str:
    return f"COPY {table} ({', '.join(COLUMNS[table])}) FROM STDIN WITH (FORMAT csv)"


class PostgresStream(Stream):
    def __init__(self, settings: PostgresSettings, stream_no: int):
        self.conn = pg_connect(settings, application_name=f"polybench-load-{stream_no}")

    def load(self, chunk: Chunk) -> None:
        with self.conn.cursor() as cur:
            for part in chunk.parts:
                with cur.copy(copy_statement(part.target)) as copy:
                    copy.write(part.payload)
                if cur.rowcount != part.rows:
                    raise LoadError(f"postgres: COPY {part.target} stored {cur.rowcount} rows, sent {part.rows}")
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()


class PostgresLoader(EngineLoader):
    engine = "postgres"
    fmt = "csv"
    method = "COPY FROM STDIN (FORMAT csv)"

    def __init__(self, settings: PostgresSettings):
        self.settings = settings

    def open_stream(self, stream_no: int) -> Stream:
        return PostgresStream(self.settings, stream_no)

    def nonempty_tables(self) -> list[str]:
        with pg_connect(self.settings, autocommit=True) as conn:
            return [t for t in TABLES if conn.execute(f"SELECT EXISTS (SELECT 1 FROM {t})").fetchone()[0]]
