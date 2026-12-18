"""Engine stores: one implementation of the workload operations per engine."""

from __future__ import annotations

from typing import Any

from polybench_common.settings import Settings

from .base import ERROR_KINDS, RETRYABLE, NewOrder, OutOfStock, Store

__all__ = ["ERROR_KINDS", "RETRYABLE", "NewOrder", "OutOfStock", "Store", "StoreFactory"]


class StoreFactory:
    """Builds the stores of one worker process (shares the MongoClient between threads)."""

    def __init__(self, engine: str, settings: Settings, *, threads: int, op_timeout_s: float, appname: str) -> None:
        self.engine = engine
        self.settings = settings
        self.op_timeout_s = op_timeout_s
        self.appname = appname
        self._mongo: Any = None
        if engine == "mongo":
            from .mongo import make_client

            self._mongo = make_client(settings.mongo, pool_size=threads, op_timeout_s=op_timeout_s, appname=appname)

    def create(self) -> Store:
        if self.engine == "postgres":
            from .postgres import PostgresStore

            return PostgresStore(self.settings.postgres, op_timeout_s=self.op_timeout_s, application_name=self.appname)
        if self.engine == "mysql":
            from .mysql import MySQLStore

            return MySQLStore(self.settings.mysql, op_timeout_s=self.op_timeout_s, application_name=self.appname)
        if self.engine == "mongo":
            from .mongo import MongoStore

            self._mongo.admin.command("ping")
            return MongoStore(self._mongo, self.settings.mongo.database)
        raise ValueError(f"unknown engine {self.engine!r}")

    def close(self) -> None:
        if self._mongo is not None:
            self._mongo.close()
