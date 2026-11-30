"""Tests for the Hacker News item adapter."""

from __future__ import annotations

from typing import Any

from clarion.collectors.hacker_news import hn_item_to_story


def test_story_link(load_fixture: Any) -> None:
    item = load_fixture("hn/story_link.json")
    story = hn_item_to_story(item)
    assert story is not None
    assert story.source == "hacker_news"
    assert story.external_id == str(item["id"])
    assert story.title == item["title"]
    assert story.url == item["url"]
    assert story.canonical_url == item["url"].rstrip("/")
    assert story.metadata["hn_type"] == "story"
    assert story.metadata["score"] == item["score"]
    assert story.idempotency_key == f"hacker_news:{item['id']}"


def test_story_text_post(load_fixture: Any) -> None:
    item = load_fixture("hn/story_text_post.json")
    story = hn_item_to_story(item)
    assert story is not None
    expected_url = f"https://news.ycombinator.com/item?id={item['id']}"
    assert story.url == expected_url
    assert story.canonical_url == expected_url
    assert story.metadata["hn_type"] == "story"


def test_comment_dropped(load_fixture: Any) -> None:
    item = load_fixture("hn/comment.json")
    assert hn_item_to_story(item) is None


def test_deleted_dropped() -> None:
    item = {"id": 1, "type": "story", "title": "x", "deleted": True, "time": 1}
    assert hn_item_to_story(item) is None  # type: ignore[arg-type]


def test_missing_title_uses_placeholder() -> None:
    item = {"id": 42, "type": "job", "time": 1_700_000_000, "score": 0}
    story = hn_item_to_story(item)  # type: ignore[arg-type]
    assert story is not None
    assert story.title == "(untitled)"
    assert story.url == "https://news.ycombinator.com/item?id=42"
    assert story.metadata["hn_type"] == "job"
