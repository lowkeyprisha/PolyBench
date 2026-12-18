"""Native bulk loaders: PostgreSQL COPY, MySQL LOAD DATA LOCAL INFILE, MongoDB insert_many."""

from __future__ import annotations

from polybench_common.settings import Settings

from .base import EngineLoader, LoadError, Stream


def make_loader(engine: str, settings: Settings) -> EngineLoader:
    if engine == "postgres":
        from .postgres import PostgresLoader

        return PostgresLoader(settings.postgres)
    if engine == "mysql":
        from .mysql import MySQLLoader

        return MySQLLoader(settings.mysql)
    if engine == "mongo":
        from .mongo import MongoLoader

        return MongoLoader(settings.mongo)
    raise ValueError(f"unknown engine {engine!r}")


__all__ = ["EngineLoader", "LoadError", "Stream", "make_loader"]
