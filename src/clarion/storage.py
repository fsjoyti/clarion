"""DuckDB persistence with append-only migrations and idempotent upserts."""

from __future__ import annotations

import json
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

import duckdb

from clarion.config import get_db_path
from clarion.models import Story

_MIGRATIONS: list[tuple[str, str]] = [
    (
        "v1",
        """
        CREATE TABLE IF NOT EXISTS stories (
            idempotency_key  VARCHAR PRIMARY KEY,
            source           VARCHAR NOT NULL,
            external_id      VARCHAR NOT NULL,
            title            VARCHAR NOT NULL,
            url              VARCHAR NOT NULL,
            canonical_url    VARCHAR NOT NULL,
            published_at     TIMESTAMPTZ NOT NULL,
            fetched_at       TIMESTAMPTZ NOT NULL,
            summary          VARCHAR,
            metadata         JSON,
            created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
            UNIQUE (source, external_id)
        );
        CREATE INDEX IF NOT EXISTS idx_stories_canonical_url ON stories (canonical_url);
        """,
    ),
    (
        # Ledger for LanceDB: DuckDB records what *should* exist so drift is detectable;
        # additive and idempotent so init_db stays safe to re-run.
        "v2",
        """
        CREATE TABLE IF NOT EXISTS vector_keys (
            idempotency_key VARCHAR PRIMARY KEY,
            content_hash    VARCHAR NOT NULL,
            embedded_at     TIMESTAMP NOT NULL
        );
        CREATE TABLE IF NOT EXISTS reconcile_runs (
            run_id           VARCHAR PRIMARY KEY,
            started_at       TIMESTAMP NOT NULL,
            finished_at      TIMESTAMP,
            duckdb_count     INTEGER,
            lancedb_count    INTEGER,
            drift_detected   BOOLEAN NOT NULL,
            missing_in_store JSON,
            orphan_in_store  JSON
        );
        """,
    ),
    (
        # Spec 004: near-duplicate clusters. Batch recompute deletes + re-inserts,
        # so no history columns; group_id changes when membership changes (by design).
        "v3",
        """
        CREATE TABLE IF NOT EXISTS story_groups (
            group_id          VARCHAR PRIMARY KEY,
            headline          VARCHAR,
            summary           VARCHAR,
            why_it_matters    VARCHAR,
            sources           JSON NOT NULL,
            uncertainty_flag  BOOLEAN NOT NULL DEFAULT FALSE,
            enrichment_status VARCHAR NOT NULL DEFAULT 'pending',
            created_at        TIMESTAMP NOT NULL,
            updated_at        TIMESTAMP NOT NULL
        );
        CREATE TABLE IF NOT EXISTS story_group_members (
            group_id        VARCHAR NOT NULL,
            idempotency_key VARCHAR NOT NULL,
            PRIMARY KEY (group_id, idempotency_key)
        );
        """,
    ),
]


def _ensure_parent(db_path: str) -> None:
    if db_path == ":memory:" or db_path.startswith(":memory:"):
        return
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)


def _apply_migrations(conn: duckdb.DuckDBPyConnection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version VARCHAR PRIMARY KEY,
            applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )
    applied = {row[0] for row in conn.execute("SELECT version FROM schema_migrations").fetchall()}
    for version, sql in _MIGRATIONS:
        if version in applied:
            continue
        conn.execute(sql)
        conn.execute("INSERT INTO schema_migrations (version) VALUES (?)", [version])


@contextmanager
def get_connection(db_path: str | None = None) -> Generator[duckdb.DuckDBPyConnection, None, None]:
    """Open DuckDB with migrations applied so callers always see the current schema."""
    path = db_path if db_path is not None else get_db_path()
    _ensure_parent(path)
    conn = duckdb.connect(path)
    try:
        _apply_migrations(conn)
        yield conn
    finally:
        conn.close()


def upsert_stories(conn: duckdb.DuckDBPyConnection, stories: list[Story]) -> dict[str, int]:
    """Insert or update stories by idempotency_key without rewriting identity columns."""
    received = len(stories)
    inserted = 0
    updated = 0

    for story in stories:
        existing = conn.execute(
            "SELECT 1 FROM stories WHERE idempotency_key = ?",
            [story.idempotency_key],
        ).fetchone()
        metadata_json = json.dumps(story.metadata)

        if existing is None:
            conn.execute(
                """
                INSERT INTO stories (
                    idempotency_key, source, external_id, title, url, canonical_url,
                    published_at, fetched_at, summary, metadata, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?::JSON, now())
                """,
                [
                    story.idempotency_key,
                    story.source,
                    story.external_id,
                    story.title,
                    story.url,
                    story.canonical_url,
                    story.published_at,
                    story.fetched_at,
                    story.summary,
                    metadata_json,
                ],
            )
            inserted += 1
        else:
            conn.execute(
                """
                UPDATE stories SET
                    title = ?,
                    url = ?,
                    canonical_url = ?,
                    summary = ?,
                    metadata = ?::JSON,
                    fetched_at = ?,
                    updated_at = now()
                WHERE idempotency_key = ?
                """,
                [
                    story.title,
                    story.url,
                    story.canonical_url,
                    story.summary,
                    metadata_json,
                    story.fetched_at,
                    story.idempotency_key,
                ],
            )
            updated += 1

    return {"received": received, "inserted": inserted, "updated": updated}


def count_stories(conn: duckdb.DuckDBPyConnection, source: str | None = None) -> int:
    """Count stored stories, optionally filtered by source."""
    if source is None:
        row = conn.execute("SELECT COUNT(*) FROM stories").fetchone()
    else:
        row = conn.execute("SELECT COUNT(*) FROM stories WHERE source = ?", [source]).fetchone()
    assert row is not None
    return int(row[0])
