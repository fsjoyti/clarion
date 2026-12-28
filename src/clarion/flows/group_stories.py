"""Batch-recompute story groups from DuckDB stories + LanceDB vectors."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime

import duckdb

from prefect import flow

from clarion.config import get_group_sim_threshold
from clarion.grouping.cluster import cluster_by_similarity
from clarion.grouping.group import StoryGroup, build_group
from clarion.models import Story
from clarion.storage import get_connection
from clarion.vectors.store import VectorStore

logger = logging.getLogger(__name__)


def _load_stories(conn: duckdb.DuckDBPyConnection) -> list[Story]:
    """Read every story row back into the domain model so grouping sees the same fields."""
    rows = conn.execute(
        """
        SELECT source, external_id, title, url, canonical_url,
               published_at, fetched_at, summary
        FROM stories
        """
    ).fetchall()
    return [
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
        for row in rows
    ]


def _persist_groups(conn: duckdb.DuckDBPyConnection, groups: list[StoryGroup]) -> None:
    """Replace all group rows in one pass; batch recompute keeps state out of the schema."""
    now = datetime.now(UTC).replace(tzinfo=None)
    conn.execute("DELETE FROM story_group_members")
    conn.execute("DELETE FROM story_groups")
    for group in groups:
        conn.execute(
            """
            INSERT INTO story_groups (
                group_id, headline, summary, why_it_matters, sources,
                uncertainty_flag, enrichment_status, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?::JSON, ?, ?, ?, ?)
            """,
            [
                group.group_id,
                group.headline,
                group.summary,
                group.why_it_matters,
                json.dumps(group.sources),
                group.uncertainty_flag,
                group.enrichment_status,
                now,
                now,
            ],
        )
    if groups:
        conn.executemany(
            "INSERT INTO story_group_members (group_id, idempotency_key) VALUES (?, ?)",
            [(group.group_id, key) for group in groups for key in group.member_keys],
        )


def _run_group(
    db_path: str | None = None,
    lancedb_path: str | None = None,
) -> dict[str, int]:
    """Cluster vector-backed stories and rewrite story_groups from scratch.

    Stories without a vector are skipped with a warning rather than crashing:
    reconciliation is spec 003's job, and grouping must survive partial embeds.
    """
    with get_connection(db_path) as conn:
        stories = _load_stories(conn)
        stories_by_key = {story.idempotency_key: story for story in stories}

        store = VectorStore(lancedb_path)
        vectors = store.fetch_vectors(sorted(stories_by_key))

        missing = sorted(set(stories_by_key) - set(vectors))
        for key in missing:
            logger.warning("skipping story without vector: %s", key)

        threshold = get_group_sim_threshold()
        clusters = cluster_by_similarity(vectors, threshold) if vectors else []
        groups = [build_group(cluster, stories_by_key) for cluster in clusters]

        _persist_groups(conn, groups)

    singletons = sum(1 for group in groups if len(group.member_keys) == 1)
    logger.info(
        "stories=%d with_vector=%d groups=%d singletons=%d",
        len(stories),
        len(vectors),
        len(groups),
        singletons,
    )
    return {
        "stories": len(stories),
        "with_vector": len(vectors),
        "groups": len(groups),
        "singletons": singletons,
    }


@flow(name="group-stories")
def group_stories_flow(
    db_path: str | None = None,
    lancedb_path: str | None = None,
) -> dict[str, int]:
    """Prefect shell so grouping has its own schedule and failure boundary."""
    return _run_group(db_path=db_path, lancedb_path=lancedb_path)


if __name__ == "__main__":
    print(group_stories_flow())
