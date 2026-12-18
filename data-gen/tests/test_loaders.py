"""Loader acceptance rules, exercised against driver-shaped fakes.

The real round trip is `make seed`; these tests pin the rules that decide whether a
chunk counts as loaded: exact row counts, and for MySQL zero warnings.
"""

from __future__ import annotations

import pytest

from datagen.chunks import Chunk, Part
from datagen.loaders.base import LoadError
from datagen.loaders.mysql import MySQLStream
from datagen.loaders.postgres import PostgresStream


def chunk(rows: int, target: str = "users") -> Chunk:
    return Chunk(phase="users", index=0, parts=[Part(target, rows, b"x\n" * rows, 2 * rows)],
                 entities=rows, logical_rows=rows, checks={}, build_s=0.0)


class FakeMySQLCursor:
    def __init__(self, conn):
        self.conn, self.rowcount, self.warning_count, self._rows = conn, 0, 0, []

    def execute(self, sql, args=None):
        self.conn.statements.append(sql)
        if sql.startswith("LOAD DATA"):
            with open(args[0], "rb") as fh:
                self.conn.files.append(fh.read())
            self.rowcount, self.warning_count = self.conn.result
        elif sql.startswith("SHOW WARNINGS"):
            self._rows = [("Warning", 1265, "Data truncated for column 'city' at row 3")]

    def fetchall(self):
        return self._rows

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeMySQLConnection:
    def __init__(self, result):
        self.result, self.statements, self.files, self.commits, self.rollbacks = result, [], [], 0, 0

    def cursor(self):
        return FakeMySQLCursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        pass


def mysql_stream(tmp_path, result) -> MySQLStream:
    s = MySQLStream.__new__(MySQLStream)
    s.conn = FakeMySQLConnection(result)
    s.path = tmp_path / "spool.csv"
    return s


def test_mysql_commits_exact_load(tmp_path):
    s = mysql_stream(tmp_path, (5, 0))
    s.load(chunk(5))
    assert s.conn.commits == 1 and s.conn.files == [b"x\n" * 5]
    s.close()
    assert not s.path.exists()


@pytest.mark.parametrize("result", [(4, 0), (5, 1), (6, 0)])
def test_mysql_rejects_skipped_rows_and_warnings(tmp_path, result):
    s = mysql_stream(tmp_path, result)
    with pytest.raises(LoadError, match="Data truncated"):
        s.load(chunk(5))
    assert s.conn.commits == 0 and s.conn.rollbacks == 1


class FakeCopy:
    def __init__(self, cur):
        self.cur = cur

    def write(self, data):
        self.cur.written.append(data)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.cur.rowcount = self.cur.stored
        return False


class FakePgCursor:
    def __init__(self, stored):
        self.stored, self.rowcount, self.written, self.statements = stored, -1, [], []

    def copy(self, sql):
        self.statements.append(sql)
        return FakeCopy(self)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakePgConnection:
    def __init__(self, stored):
        self.cur, self.commits = FakePgCursor(stored), 0

    def cursor(self):
        return self.cur

    def commit(self):
        self.commits += 1


def pg_stream(stored) -> PostgresStream:
    s = PostgresStream.__new__(PostgresStream)
    s.conn = FakePgConnection(stored)
    return s


def test_postgres_copies_and_commits():
    s = pg_stream(3)
    s.load(chunk(3))
    assert s.conn.commits == 1
    assert s.conn.cur.statements[0].startswith("COPY users (user_id, email")
    assert s.conn.cur.written == [b"x\n" * 3]


def test_postgres_rejects_row_count_mismatch():
    s = pg_stream(2)
    with pytest.raises(LoadError, match="stored 2 rows, sent 3"):
        s.load(chunk(3))
    assert s.conn.commits == 0
