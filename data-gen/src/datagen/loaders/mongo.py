"""MongoDB: unordered insert_many of pre-encoded BSON documents.

Workers encode documents to BSON; the loader wraps the bytes in RawBSONDocument,
which PyMongo sends without decoding or re-encoding. Unordered batches let the
server apply a batch without stopping at the first failure; any failure still
raises BulkWriteError, so a partial load is never silent. Validators stay on:
every engine enforces its integrity rules during the load.
"""

from __future__ import annotations

from bson.raw_bson import RawBSONDocument
from polybench_common.clients import mongo_client
from polybench_common.domain import COLLECTIONS
from polybench_common.settings import MongoSettings
from pymongo.write_concern import WriteConcern

from ..chunks import Chunk
from .base import EngineLoader, LoadError, Stream

DURABLE = WriteConcern(w="majority", j=True, wtimeout=120_000)


class MongoStream(Stream):
    def __init__(self, settings: MongoSettings, stream_no: int):
        self.client = mongo_client(settings, appname=f"polybench-load-{stream_no}")
        self.db = self.client.get_database(settings.database, write_concern=DURABLE)

    def load(self, chunk: Chunk) -> None:
        for part in chunk.parts:
            result = self.db[part.target].insert_many([RawBSONDocument(d) for d in part.payload], ordered=False)
            if not result.acknowledged:
                raise LoadError(f"mongo: insert_many into {part.target} was not acknowledged")

    def close(self) -> None:
        self.client.close()


class MongoLoader(EngineLoader):
    engine = "mongo"
    fmt = "bson"
    method = "insert_many(ordered=False) of raw BSON, w:majority j:true"

    def __init__(self, settings: MongoSettings):
        self.settings = settings

    def open_stream(self, stream_no: int) -> Stream:
        return MongoStream(self.settings, stream_no)

    def nonempty_tables(self) -> list[str]:
        with mongo_client(self.settings) as client:
            db = client[self.settings.database]
            return [c for c in COLLECTIONS if db[c].find_one({}, {"_id": 1}) is not None]
