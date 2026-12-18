"""The loader contract shared by the three engines.

A stream is one client connection that loads chunks in order. Every chunk is one
transaction committed with the engine's durable-commit setting (PostgreSQL
synchronous_commit=on, InnoDB flush_log_at_trx_commit=1 + sync_binlog=1, MongoDB
w:majority + j:true), so each engine pays one durable flush per chunk.
"""

from __future__ import annotations

from abc import ABC, abstractmethod

from ..chunks import Chunk


class LoadError(RuntimeError):
    """The server accepted something other than exactly the rows that were sent."""


class Stream(ABC):
    @abstractmethod
    def load(self, chunk: Chunk) -> None:
        """Writes every part of the chunk and commits; raises LoadError on any discrepancy."""

    @abstractmethod
    def close(self) -> None: ...


class EngineLoader(ABC):
    engine: str
    fmt: str          # chunk encoding this engine consumes: 'csv' or 'bson'
    method: str       # human-readable bulk path, recorded in results

    @abstractmethod
    def open_stream(self, stream_no: int) -> Stream: ...

    @abstractmethod
    def nonempty_tables(self) -> list[str]:
        """Managed tables/collections that already hold rows (a load needs all empty)."""
