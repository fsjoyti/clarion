"""Tests for DuckDB story upsert idempotency."""

from __future__ import annotations

from datetime import UTC, datetime

from clarion.models import Story
from clarion.storage import count_stories, get_connection, upsert_stories


def _story(
    external_id: str = "1",
    title: str = "Hello",
    url: str = "https://example.com/a",
    fetched_at: datetime | None = None,
    summary: str | None = None,
) -> Story:
    return Story(
        source="hacker_news",
        external_id=external_id,
        title=title,
        url=url,
        canonical_url=url,
        published_at=datetime(2024, 1, 1, tzinfo=UTC),
        fetched_at=fetched_at or datetime(2024, 1, 2, tzinfo=UTC),
        metadata={"hn_type": "story", "score": 1},
        summary=summary,
    )


def test_upsert_inserts_new_stories() -> None:
    with get_connection(":memory:") as conn:
        result = upsert_stories(conn, [_story("1"), _story("2")])
        assert result == {"received": 2, "inserted": 2, "updated": 0}
        assert count_stories(conn) == 2
        assert count_stories(conn, source="hacker_news") == 2


def test_upsert_is_idempotent() -> None:
    stories = [_story("1"), _story("2")]
    with get_connection(":memory:") as conn:
        first = upsert_stories(conn, stories)
        second = upsert_stories(conn, stories)
        assert first["inserted"] == 2
        assert second == {"received": 2, "inserted": 0, "updated": 2}
        assert count_stories(conn) == 2


def test_upsert_updates_mutable_fields_only() -> None:
    original = _story(
        "1",
        title="Old",
        url="https://example.com/old",
        fetched_at=datetime(2024, 1, 2, tzinfo=UTC),
        summary="Old summary",
    )
    updated = Story(
        source="hacker_news",
        external_id="1",
        title="New",
        url="https://example.com/new",
        canonical_url="https://example.com/new",
        published_at=datetime(2025, 6, 1, tzinfo=UTC),  # must not overwrite
        fetched_at=datetime(2024, 2, 1, tzinfo=UTC),
        metadata={"hn_type": "story", "score": 99},
        summary="New summary",
    )
    with get_connection(":memory:") as conn:
        upsert_stories(conn, [original])
        upsert_stories(conn, [updated])
        row = conn.execute(
            """
            SELECT title, url, canonical_url, published_at, fetched_at, summary, metadata
            FROM stories WHERE idempotency_key = ?
            """,
            [original.idempotency_key],
        ).fetchone()
        assert row is not None
        assert row[0] == "New"
        assert row[1] == "https://example.com/new"
        assert row[2] == "https://example.com/new"
        assert row[3] == original.published_at
        assert row[4] == updated.fetched_at
        assert row[5] == "New summary"
        assert "99" in str(row[6])


def test_empty_upsert() -> None:
    with get_connection(":memory:") as conn:
        result = upsert_stories(conn, [])
        assert result == {"received": 0, "inserted": 0, "updated": 0}
        assert count_stories(conn) == 0


def test_count_filters_by_source() -> None:
    with get_connection(":memory:") as conn:
        upsert_stories(conn, [_story("1")])
        assert count_stories(conn, source="rss") == 0
        assert count_stories(conn, source="hacker_news") == 1
