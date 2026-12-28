"""Integration tests for group_stories_flow: partition coverage, idempotence, skip behavior."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from clarion.flows.group_stories import _run_group
from clarion.grouping.group import compute_group_id
from clarion.models import Story
from clarion.storage import get_connection, upsert_stories
from clarion.vectors.store import VectorRecord, VectorStore


def _story(item: dict[str, Any]) -> Story:
    return Story(
        source=item["source"],
        external_id=item["external_id"],
        title=item["title"],
        url=item["url"],
        canonical_url=item["url"],
        published_at=datetime(2026, 1, 1, tzinfo=UTC),
        summary=item.get("summary"),
    )


@pytest.fixture
def seeded(tmp_path: Any, load_fixture: Any) -> tuple[str, str, dict[str, Any]]:
    """Ingest the grouping fixture into a temp DuckDB and LanceDB; return paths and rows."""
    db_path = str(tmp_path / "clarion.duckdb")
    lance_path = str(tmp_path / "lancedb")
    raw = load_fixture("grouping/stories_with_vectors.json")
    with get_connection(db_path) as conn:
        upsert_stories(conn, [_story(item) for item in raw["stories"]])
    store = VectorStore(lance_path)
    store.upsert(
        [
            VectorRecord(
                idempotency_key=key,
                vector=[float(v) for v in vector],
                title="n/a",
                source=key.split(":")[0],
                embedded_at=datetime(2026, 12, 20, tzinfo=UTC),
            )
            for key, vector in raw["vectors"].items()
        ]
    )
    return db_path, lance_path, raw


def _snapshot(db_path: str) -> dict[str, list[str]]:
    """Read groups + members back out of DuckDB as {group_id: sorted member keys}."""
    with get_connection(db_path) as conn:
        rows = conn.execute(
            """
            SELECT g.group_id, m.idempotency_key
            FROM story_groups g JOIN story_group_members m USING (group_id)
            ORDER BY g.group_id, m.idempotency_key
            """
        ).fetchall()
    snapshot: dict[str, list[str]] = {}
    for group_id, key in rows:
        snapshot.setdefault(str(group_id), []).append(str(key))
    return snapshot


def test_run_covers_every_story_exactly_once(seeded: tuple[str, str, dict[str, Any]]) -> None:
    db_path, lance_path, raw = seeded
    result = _run_group(db_path=db_path, lancedb_path=lance_path)
    expected_keys = {f"{s['source']}:{s['external_id']}" for s in raw["stories"]}

    assert result == {
        "stories": len(expected_keys),
        "with_vector": len(raw["vectors"]),
        "groups": result["groups"],
        "singletons": result["singletons"],
    }
    assert result["groups"] - result["singletons"] > 0, "fixture must contain a merged group"

    snapshot = _snapshot(db_path)
    flat = [key for members in snapshot.values() for key in members]
    assert len(flat) == len(set(flat)) == len(expected_keys)
    assert set(flat) == expected_keys
    # group ids match their membership hash, so they are stable by construction
    for group_id, members in snapshot.items():
        assert group_id == compute_group_id(members)


def test_second_run_is_idempotent(seeded: tuple[str, str, dict[str, Any]]) -> None:
    db_path, lance_path, _ = seeded
    _run_group(db_path=db_path, lancedb_path=lance_path)
    first = _snapshot(db_path)
    second_result = _run_group(db_path=db_path, lancedb_path=lance_path)
    assert _snapshot(db_path) == first
    assert second_result["groups"] == len(first)


def test_added_duplicate_grows_group_and_changes_its_id(
    seeded: tuple[str, str, dict[str, Any]],
) -> None:
    db_path, lance_path, raw = seeded
    _run_group(db_path=db_path, lancedb_path=lance_path)
    before = _snapshot(db_path)

    sqlite_hn = "hacker_news:41000008"
    original_group = next(gid for gid, members in before.items() if sqlite_hn in members)
    assert len(before[original_group]) == 2  # hn + github copy

    duplicate = {
        "source": "rss:dupfeed",
        "external_id": "dup-1",
        "title": "SQLite as an analytical database (syndicated)",
        "url": "https://dup.example.com/sqlite-analytics",
        "summary": None,
    }
    dup_key = f"{duplicate['source']}:{duplicate['external_id']}"
    with get_connection(db_path) as conn:
        upsert_stories(conn, [_story(duplicate)])
    store = VectorStore(lance_path)
    store.upsert(
        [
            VectorRecord(
                idempotency_key=dup_key,
                vector=[float(v) for v in raw["vectors"][sqlite_hn]],
                title=duplicate["title"],
                source=duplicate["source"],
                embedded_at=datetime(2026, 12, 20, tzinfo=UTC),
            )
        ]
    )

    _run_group(db_path=db_path, lancedb_path=lance_path)
    after = _snapshot(db_path)
    new_group = next(gid for gid, members in after.items() if sqlite_hn in members)
    assert new_group != original_group, "membership changed, so group_id must change too"
    assert len(after[new_group]) == 3
    assert original_group not in after


def test_story_without_vector_is_skipped_and_logged(
    seeded: tuple[str, str, dict[str, Any]], caplog: pytest.LogCaptureFixture
) -> None:
    db_path, lance_path, raw = seeded
    orphan = {
        "source": "rss:novector",
        "external_id": "nv-1",
        "title": "A story nobody embedded",
        "url": "https://novector.example.com/1",
        "summary": None,
    }
    orphan_key = f"{orphan['source']}:{orphan['external_id']}"
    with get_connection(db_path) as conn:
        upsert_stories(conn, [_story(orphan)])

    with caplog.at_level("WARNING"):
        result = _run_group(db_path=db_path, lancedb_path=lance_path)

    assert result["stories"] == len(raw["stories"]) + 1
    assert result["with_vector"] == len(raw["vectors"])
    assert orphan_key in caplog.text
    snapshot = _snapshot(db_path)
    flat = {key for members in snapshot.values() for key in members}
    assert orphan_key not in flat
    assert flat == {f"{s['source']}:{s['external_id']}" for s in raw["stories"]}
