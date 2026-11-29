"""Tests for RSS and Atom entry adaptation."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import feedparser

from clarion.collectors.hacker_news import hn_item_to_story
from clarion.collectors.rss import rss_entry_to_story

FIXTURES_DIR = Path(__file__).parent / "fixtures" / "rss"


def _entries(filename: str) -> list[Any]:
    return feedparser.parse((FIXTURES_DIR / filename).read_bytes()).entries


def test_atom_entry_uses_published() -> None:
    entry = _entries("atom_sample.xml")[0]
    story = rss_entry_to_story(entry, "https://example.test/atom")
    assert story is not None
    assert story.published_at == datetime(2026, 11, 29, 22, 28, 22, tzinfo=UTC)
    assert story.metadata["author"] == "Simon Willison"


def test_atom_entry_without_published_uses_updated() -> None:
    entry = _entries("atom_sample.xml")[1]
    story = rss_entry_to_story(entry, "https://example.test/atom")
    assert story is not None
    assert story.published_at == datetime(2026, 11, 28, 17, 45, 40, tzinfo=UTC)


def test_rss2_entry_has_feed_namespaced_identity() -> None:
    entry = _entries("rss2_sample.xml")[0]
    story = rss_entry_to_story(entry, "https://planetpython.org/rss20.xml")
    assert story is not None
    assert story.source == "rss"
    assert story.external_id == (
        "https://planetpython.org/rss20.xml::"
        "https://www.thepythoncodingstack.com/p/5-how-do-we-know-it-really-finished-the-job"
    )
    assert (
        story.url
        == "https://www.thepythoncodingstack.com/p/5-how-do-we-know-it-really-finished-the-job"
    )
    assert story.published_at == datetime(2026, 11, 29, 11, 49, 38, tzinfo=UTC)


def test_same_guid_in_different_feeds_has_distinct_identity() -> None:
    entry = _entries("rss2_sample.xml")[0]
    first = rss_entry_to_story(entry, "https://first.example/feed.xml")
    second = rss_entry_to_story(entry, "https://second.example/feed.xml")
    assert first is not None
    assert second is not None
    assert first.idempotency_key != second.idempotency_key
    assert first.canonical_url == second.canonical_url


def test_hacker_news_and_rss_share_canonical_url() -> None:
    entry = _entries("rss2_sample.xml")[0]
    rss_story = rss_entry_to_story(entry, "https://planetpython.org/rss20.xml")
    hn_story = hn_item_to_story(
        {
            "id": 42,
            "type": "story",
            "title": entry.title,
            "url": entry.link,
            "time": 1_700_000_000,
        }
    )
    assert rss_story is not None
    assert hn_story is not None
    assert rss_story.idempotency_key != hn_story.idempotency_key
    assert rss_story.canonical_url == hn_story.canonical_url


def test_missing_link_is_dropped() -> None:
    assert rss_entry_to_story({"title": "No link"}, "https://example.test/feed") is None
