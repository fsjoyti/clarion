"""Embed unembedded (or changed) stories into LanceDB and record them in the ledger."""

from __future__ import annotations

import logging
from datetime import UTC, datetime

import duckdb
from prefect import flow, task

from clarion.models import Story
from clarion.storage import get_connection
from clarion.vectors.embed import (
    compute_content_hash,
    embed_texts,
    story_to_embedding_text,
)
from clarion.vectors.store import VectorRecord, VectorStore

logger = logging.getLogger(__name__)


def _load_stories(conn: duckdb.DuckDBPyConnection) -> list[Story]:
    """Read every story row back into the domain model for hashing and embedding."""
    rows = conn.execute(
        """
        SELECT source, external_id, title, url, canonical_url,
               published_at, fetched_at, summary, metadata
        FROM stories
        """
    ).fetchall()
    stories: list[Story] = []
    for row in rows:
        stories.append(
            Story(
                source=row[0],
                external_id=str(row[1]),
                title=row[2],
                url=row[3],
                canonical_url=row[4],
                published_at=row[5],
                fetched_at=row[6],
                summary=row[7],
                metadata={},
            )
        )
    return stories


def _select_pending(
    conn: duckdb.DuckDBPyConnection,
    stories: list[Story],
) -> tuple[list[Story], int]:
    """Pick stories whose content hash is missing from or stale in the ledger."""
    pending: list[Story] = []
    skipped = 0
    for story in stories:
        content_hash = compute_content_hash(story.title, story.summary)
        row = conn.execute(
            "SELECT content_hash FROM vector_keys WHERE idempotency_key = ?",
            [story.idempotency_key],
        ).fetchone()
        if row is not None and row[0] == content_hash:
            skipped += 1
        else:
            pending.append(story)
    return pending, skipped


@task
def _embed_batch(texts: list[str]) -> list[list[float]]:
    """Batch-encode all pending texts in one model pass instead of per-story calls."""
    return embed_texts(texts)


def _run_embed(
    db_path: str | None = None,
    lancedb_path: str | None = None,
) -> dict[str, int]:
    """Embed pending stories; write LanceDB first so a failure leaves the ledger honest.

    Ordering is the whole failure model: if the store upsert fails, no ledger row is
    written and the next run retries (at-least-once + reconcile, never two-phase commit).
    """
    with get_connection(db_path) as conn:
        stories = _load_stories(conn)
        pending, skipped = _select_pending(conn, stories)
        total = len(stories)
        selected = len(pending)

        if pending:
            texts = [story_to_embedding_text(story) for story in pending]
            vectors = _embed_batch(texts)
            embedded_at = datetime.now(UTC)
            records = [
                VectorRecord(
                    idempotency_key=story.idempotency_key,
                    vector=vector,
                    title=story.title,
                    source=story.source,
                    embedded_at=embedded_at,
                )
                for story, vector in zip(pending, vectors, strict=True)
            ]
            store = VectorStore(lancedb_path)
            store.upsert(records)

            inserted = 0
            updated = 0
            for story, record in zip(pending, records, strict=True):
                content_hash = compute_content_hash(story.title, story.summary)
                existing = conn.execute(
                    "SELECT 1 FROM vector_keys WHERE idempotency_key = ?",
                    [story.idempotency_key],
                ).fetchone()
                if existing is None:
                    conn.execute(
                        "INSERT INTO vector_keys "
                        "(idempotency_key, content_hash, embedded_at) "
                        "VALUES (?, ?, ?)",
                        [
                            record.idempotency_key,
                            content_hash,
                            record.embedded_at.replace(tzinfo=None),
                        ],
                    )
                    inserted += 1
                else:
                    conn.execute(
                        "UPDATE vector_keys SET content_hash = ?, embedded_at = ? "
                        "WHERE idempotency_key = ?",
                        [
                            content_hash,
                            record.embedded_at.replace(tzinfo=None),
                            record.idempotency_key,
                        ],
                    )
                    updated += 1
        else:
            inserted = 0
            updated = 0

    logger.info("total=%d selected=%d embedded=%d skipped=%d", total, selected, selected, skipped)
    return {
        "total": total,
        "selected": selected,
        "embedded": selected,
        "skipped": skipped,
        "inserted": inserted,
        "updated": updated,
    }


@flow(name="embed-stories")
def embed_stories_flow(
    db_path: str | None = None,
    lancedb_path: str | None = None,
) -> dict[str, int]:
    """Prefect shell so embedding can fail without touching ingest or reconcile."""
    return _run_embed(db_path=db_path, lancedb_path=lancedb_path)


if __name__ == "__main__":
    print(embed_stories_flow())
