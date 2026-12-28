"""Tests for StoryGroup construction: stable ids, deduped sources, pending enrichment."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from clarion.grouping.cluster import cluster_by_similarity
from clarion.grouping.group import build_group, compute_group_id
from clarion.models import Story


def _story(source: str, external_id: str, title: str = "T") -> Story:
    return Story(
        source=source,
        external_id=external_id,
        title=title,
        url=f"https://example.com/{external_id}",
        canonical_url=f"https://example.com/{external_id}",
        published_at=datetime(2026, 1, 1, tzinfo=UTC),
    )


def test_compute_group_id_is_order_independent() -> None:
    keys = ["b:2", "a:1", "c:3"]
    assert compute_group_id(keys) == compute_group_id(sorted(keys))
    assert compute_group_id(list(reversed(keys))) == compute_group_id(keys)


def test_compute_group_id_differs_for_different_membership() -> None:
    assert compute_group_id(["a:1", "b:2"]) != compute_group_id(["a:1", "b:3"])


def test_build_group_two_members_dedupes_and_sorts_sources() -> None:
    stories = {
        "rss:x": _story("rss", "x"),
        "hn:y": _story("hacker_news", "y"),
        "hn:z": _story("hacker_news", "z"),
    }
    group = build_group(["hn:z", "rss:x", "hn:y"], stories)
    assert group.member_keys == ["hn:y", "hn:z", "rss:x"]
    assert group.sources == ["hacker_news", "rss"]
    assert group.group_id == compute_group_id(["hn:y", "hn:z", "rss:x"])
    assert group.enrichment_status == "pending"
    assert group.headline is None
    assert group.summary is None
    assert group.why_it_matters is None
    assert group.uncertainty_flag is False


def test_build_group_singleton_has_one_member_and_one_source() -> None:
    stories = {"solo:1": _story("github", "solo/1")}
    group = build_group(["solo:1"], stories)
    assert group.member_keys == ["solo:1"]
    assert group.sources == ["github"]


def test_build_group_raises_keyerror_on_unknown_member() -> None:
    stories = {"a:1": _story("rss", "1")}
    with pytest.raises(KeyError):
        build_group(["a:1", "ghost:9"], stories)


def test_fixture_cross_source_near_duplicates_share_a_group(load_fixture: Any) -> None:
    """The spec's DoD evidence: HN + GitHub copies of one event cluster together."""
    fixture = load_fixture("grouping/stories_with_vectors.json")
    vectors = {key: [float(v) for v in vec] for key, vec in fixture["vectors"].items()}
    stories = {
        f"{item['source']}:{item['external_id']}": _story(
            item["source"], item["external_id"], item["title"]
        )
        for item in fixture["stories"]
    }
    clusters = cluster_by_similarity(vectors)
    sqlite_cluster = next(
        cluster
        for cluster in clusters
        if "hacker_news:41000008" in cluster and "github:sqlite/sqlite@tag-3.49" in cluster
    )
    group = build_group(sqlite_cluster, stories)
    assert len(group.member_keys) >= 2
    assert "hacker_news" in group.sources
    assert "github" in group.sources
