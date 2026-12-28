"""LanceDB adapter: the single writer to the vector store, keyed by idempotency_key."""

from __future__ import annotations

import logging
from datetime import datetime
from pathlib import Path
from typing import Any

import lancedb
import pyarrow as pa  # type: ignore[import-untyped]
from pydantic import BaseModel

from clarion.config import get_lancedb_path
from clarion.vectors.embed import EMBEDDING_DIM

logger = logging.getLogger(__name__)

_KEY_COLUMN = "idempotency_key"
_SCAN_LIMIT = 1_000_000


class VectorRecord(BaseModel):
    """One embedded story row destined for the LanceDB table."""

    idempotency_key: str
    vector: list[float]
    title: str
    source: str
    embedded_at: datetime


class VectorHit(BaseModel):
    """One ranked search result with cosine similarity in descending order."""

    idempotency_key: str
    score: float
    title: str
    source: str


def _table_schema() -> pa.Schema:
    """Fixed-width vector column keeps dimension mistakes out of the store."""
    return pa.schema(
        [
            pa.field(_KEY_COLUMN, pa.string()),
            pa.field("vector", pa.list_(pa.float32(), EMBEDDING_DIM)),
            pa.field("title", pa.string()),
            pa.field("source", pa.string()),
            pa.field("embedded_at", pa.timestamp("us")),
        ]
    )


class VectorStore:
    """Thin LanceDB wrapper; embed_stories_flow is its only intended writer."""

    def __init__(self, path: str | None = None, table_name: str = "story_vectors") -> None:
        self.path = path if path is not None else get_lancedb_path()
        self.table_name = table_name
        if self.path != ":memory:" and self.path != "memory://":
            Path(self.path).mkdir(parents=True, exist_ok=True)
        self._db = lancedb.connect(self.path)
        self._table = self._open_table()

    def _open_table(self) -> Any:
        """Open the table lazily so empty embed runs never create stray LanceDB files."""
        names = list(self._db.table_names())
        if self.table_name in names:
            return self._db.open_table(self.table_name)
        logger.info("creating lance table=%s at %s", self.table_name, self.path)
        return self._db.create_table(self.table_name, schema=_table_schema())

    def upsert(self, records: list[VectorRecord]) -> None:
        """Merge by key so repeated runs update in place instead of appending duplicates."""
        if not records:
            return
        rows = [record.model_dump() for record in records]
        self._table.merge_insert(
            _KEY_COLUMN
        ).when_matched_update_all().when_not_matched_insert_all().execute(rows)

    def search(self, query_vec: list[float], k: int = 10) -> list[VectorHit]:
        """Return top-k hits ordered by descending cosine similarity (1 - distance)."""
        raw = self._table.search(query_vec).metric("cosine").limit(k).to_list()
        hits = [
            VectorHit(
                idempotency_key=row[_KEY_COLUMN],
                score=1.0 - float(row["_distance"]),
                title=str(row["title"]),
                source=str(row["source"]),
            )
            for row in raw
        ]
        return sorted(hits, key=lambda hit: hit.score, reverse=True)

    def fetch_vectors(self, keys: list[str]) -> dict[str, list[float]]:
        """Read stored vectors for the given keys; missing keys are simply absent.

        Grouping (spec 004) needs the vectors themselves, not ranked hits, so it
        reads through this adapter instead of touching LanceDB directly.
        """
        if not keys:
            return {}
        quoted = ", ".join(f"'{key.replace(chr(39), chr(39) * 2)}'" for key in keys)
        rows = self._table.search().where(f"{_KEY_COLUMN} IN ({quoted})").limit(len(keys)).to_list()
        return {str(row[_KEY_COLUMN]): [float(value) for value in row["vector"]] for row in rows}

    def delete(self, keys: list[str]) -> None:
        """Remove rows by key; used by tests to simulate direct-store drift."""
        if not keys:
            return
        quoted = ", ".join(f"'{key.replace(chr(39), chr(39) * 2)}'" for key in keys)
        self._table.delete(f"{_KEY_COLUMN} IN ({quoted})")

    def list_keys(self) -> set[str]:
        """Scan only the key column so reconcile never loads vectors into memory."""
        table = self._table
        total = table.count_rows()
        keys: set[str] = set()
        offset = 0
        while offset < total:
            rows = table.search().limit(_SCAN_LIMIT).offset(offset).select([_KEY_COLUMN]).to_list()
            if not rows:
                break
            keys.update(str(row[_KEY_COLUMN]) for row in rows)
            offset += len(rows)
        return keys

    def count(self) -> int:
        """Row count straight from the table metadata."""
        return int(self._table.count_rows())
