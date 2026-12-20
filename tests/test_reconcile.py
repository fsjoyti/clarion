"""Tests for the embed ledger + reconcile flow: at-least-once writes, drift reported only."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest

import clarion.vectors.embed as embed_module
from clarion.flows.embed_stories import _run_embed
from clarion.flows.reconcile_vectors import _run_reconcile
from clarion.models import Story
from clarion.storage import get_connection, upsert_stories
from clarion.vectors.store import VectorRecord, VectorStore


class _FakeModel:
    """Deterministic fake so no test round-trips the embedding model."""

    def encode(self, texts: list[str], **kwargs: object) -> Any:
        import numpy as np

        return np.array(
            [[float(len(text)) % 7.0] * embed_module.EMBEDDING_DIM for text in texts],
            dtype=np.float32,
        )


@pytest.fixture(autouse=True)
def fake_model(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(embed_module, "_model", _FakeModel())


@pytest.fixture
def seeded(tmp_path: Any, load_fixture: Any) -> tuple[str, str, list[dict[str, Any]]]:
    """Ingest the ten fixture stories into a temp DuckDB; return paths and raw rows."""
    db_path = str(tmp_path / "clarion.duckdb")
    lance_path = str(tmp_path / "lancedb")
    raw = load_fixture("embed/stories.json")
    stories = [
        Story(
            source=item["source"],
            external_id=item["external_id"],
            title=item["title"],
            url=item["url"],
            canonical_url=item["url"],
            published_at=datetime(2026, 1, 1, tzinfo=UTC),
            summary=item.get("summary"),
        )
        for item in raw
    ]
    with get_connection(db_path) as conn:
        upsert_stories(conn, stories)
    return db_path, lance_path, raw


def test_embed_twice_then_third_run_embeds_nothing(
    seeded: tuple[str, str, list[dict[str, Any]]],
) -> None:
    db_path, lance_path, raw = seeded
    first = _run_embed(db_path=db_path, lancedb_path=lance_path)
    assert first["embedded"] == len(raw) > 0
    assert first["skipped"] == 0

    second = _run_embed(db_path=db_path, lancedb_path=lance_path)
    assert second["embedded"] == 0
    assert second["skipped"] == len(raw)

    # DoD: every story has a ledger row and a store vector
    with get_connection(db_path) as conn:
        story_count = conn.execute("SELECT COUNT(*) FROM stories").fetchone()[0]
        ledger_count = conn.execute("SELECT COUNT(*) FROM vector_keys").fetchone()[0]
    assert story_count == ledger_count == len(raw)
    assert VectorStore(lance_path).count() == story_count


def test_changed_summary_triggers_reembed_but_new_fetch_does_not(
    seeded: tuple[str, str, list[dict[str, Any]]],
) -> None:
    db_path, lance_path, raw = seeded
    _run_embed(db_path=db_path, lancedb_path=lance_path)

    target = raw[0]
    updated = Story(
        source=target["source"],
        external_id=target["external_id"],
        title=target["title"],
        url=target["url"],
        canonical_url=target["url"],
        published_at=datetime(2026, 1, 1, tzinfo=UTC),
        fetched_at=datetime(2026, 2, 1, tzinfo=UTC),  # fetch-only change: must not re-embed
        summary="A brand new summary that changes the content hash.",
    )
    with get_connection(db_path) as conn:
        upsert_stories(conn, [updated])
    result = _run_embed(db_path=db_path, lancedb_path=lance_path)
    assert result["embedded"] == 1
    assert result["updated"] == 1
    assert result["skipped"] == len(raw) - 1

    with get_connection(db_path) as conn:
        ledger_count = conn.execute("SELECT COUNT(*) FROM vector_keys").fetchone()[0]
    assert ledger_count == len(raw)
    assert VectorStore(lance_path).count() == len(raw)


def test_clean_database_reports_zero_drift(seeded: tuple[str, str, list[dict[str, Any]]]) -> None:
    db_path, lance_path, raw = seeded
    _run_embed(db_path=db_path, lancedb_path=lance_path)
    result = _run_reconcile(db_path=db_path, lancedb_path=lance_path)
    assert result["drift"] == 0
    assert result["missing"] == 0
    assert result["orphan"] == 0
    assert result["duckdb_count"] == len(raw)
    assert result["lancedb_count"] == len(raw)


def test_store_deletion_surfaces_as_missing_in_store(
    seeded: tuple[str, str, list[dict[str, Any]]],
) -> None:
    db_path, lance_path, raw = seeded
    _run_embed(db_path=db_path, lancedb_path=lance_path)

    lost_key = f"{raw[2]['source']}:{raw[2]['external_id']}"
    VectorStore(lance_path).delete([lost_key])

    result = _run_reconcile(db_path=db_path, lancedb_path=lance_path)
    assert result["drift"] == 1
    assert result["missing"] == 1
    assert result["orphan"] == 0

    with get_connection(db_path) as conn:
        row = conn.execute(
            "SELECT missing_in_store, orphan_in_store, drift_detected "
            "FROM reconcile_runs ORDER BY started_at DESC LIMIT 1"
        ).fetchone()
    assert row is not None
    assert json.loads(row[0]) == [lost_key]
    assert json.loads(row[1]) == []
    assert row[2] is True


def test_orphan_vector_surfaces_and_is_not_repaired(
    seeded: tuple[str, str, list[dict[str, Any]]],
) -> None:
    db_path, lance_path, _raw = seeded
    _run_embed(db_path=db_path, lancedb_path=lance_path)

    store = VectorStore(lance_path)
    store.upsert(
        [
            VectorRecord(
                idempotency_key="ghost:not-in-ledger",
                vector=[0.5] * embed_module.EMBEDDING_DIM,
                title="Ghost story",
                source="hacker_news",
                embedded_at=datetime(2026, 12, 20, tzinfo=UTC),
            )
        ]
    )

    result = _run_reconcile(db_path=db_path, lancedb_path=lance_path)
    assert result["drift"] == 1
    assert result["orphan"] == 1
    assert result["missing"] == 0
    # report only: the orphan must still be there afterwards
    assert "ghost:not-in-ledger" in VectorStore(lance_path).list_keys()


def test_reconcile_writes_one_audit_row_per_call(
    seeded: tuple[str, str, list[dict[str, Any]]],
) -> None:
    db_path, lance_path, raw = seeded
    _run_embed(db_path=db_path, lancedb_path=lance_path)
    _run_reconcile(db_path=db_path, lancedb_path=lance_path)
    _run_reconcile(db_path=db_path, lancedb_path=lance_path)
    with get_connection(db_path) as conn:
        rows = conn.execute("SELECT duckdb_count, lancedb_count FROM reconcile_runs").fetchall()
    assert len(rows) == 2
    assert all(row[0] == len(raw) and row[1] == len(raw) for row in rows)
