"""Tests for the LanceDB VectorStore adapter using the committed embed fixture."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from clarion.vectors.store import VectorRecord, VectorStore


@pytest.fixture
def stories(load_fixture: Any) -> list[dict[str, Any]]:
    """Ten hand-written story dicts with deterministic unit vectors."""
    return load_fixture("embed/stories.json")


@pytest.fixture
def store(tmp_path: Any) -> VectorStore:
    """Fresh LanceDB directory per test so runs never share state."""
    return VectorStore(str(tmp_path / "lancedb"))


def _record(story: dict[str, Any], title: str | None = None) -> VectorRecord:
    key = f"{story['source']}:{story['external_id']}"
    return VectorRecord(
        idempotency_key=key,
        vector=[float(v) for v in story["vector"]],
        title=title if title is not None else story["title"],
        source=story["source"],
        embedded_at=datetime(2026, 12, 20, tzinfo=UTC),
    )


def test_upsert_then_count_and_list_keys(store: VectorStore, stories: list[dict[str, Any]]) -> None:
    store.upsert([_record(s) for s in stories[:3]])
    assert store.count() == 3
    keys = store.list_keys()
    assert keys == {f"{s['source']}:{s['external_id']}" for s in stories[:3]}


def test_upsert_same_records_is_idempotent(
    store: VectorStore, stories: list[dict[str, Any]]
) -> None:
    records = [_record(s) for s in stories[:3]]
    store.upsert(records)
    store.upsert(records)
    assert store.count() == 3


def test_upsert_changed_title_updates_in_place(
    store: VectorStore, stories: list[dict[str, Any]]
) -> None:
    store.upsert([_record(s) for s in stories[:3]])
    changed = stories[0]
    store.upsert([_record(changed, title="Completely New Title")])
    assert store.count() == 3
    hits = store.search([float(v) for v in changed["vector"]], k=1)
    assert hits[0].title == "Completely New Title"


def test_search_ranks_by_descending_cosine_score(
    store: VectorStore, stories: list[dict[str, Any]]
) -> None:
    store.upsert([_record(s) for s in stories])
    target = stories[7]  # one half of the near-duplicate pair
    hits = store.search([float(v) for v in target["vector"]], k=10)
    assert len(hits) == 10
    scores = [hit.score for hit in hits]
    assert scores == sorted(scores, reverse=True)
    top_key = f"{target['source']}:{target['external_id']}"
    assert hits[0].idempotency_key == top_key
    assert hits[0].score == pytest.approx(1.0, abs=1e-4)
    # the near-duplicate (same title, different key) must rank second
    dup_key = f"{stories[8]['source']}:{stories[8]['external_id']}"
    assert hits[1].idempotency_key == dup_key
    assert hits[1].score > scores[2]


def test_delete_removes_only_requested_keys(
    store: VectorStore, stories: list[dict[str, Any]]
) -> None:
    three = [_record(s) for s in stories[:3]]
    store.upsert(three)
    store.delete([three[0].idempotency_key, three[1].idempotency_key])
    assert store.count() == 1
    assert store.list_keys() == {three[2].idempotency_key}


def test_search_k_limits_hits(store: VectorStore, stories: list[dict[str, Any]]) -> None:
    store.upsert([_record(s) for s in stories])
    assert store.count() == 10
    hits = store.search([float(v) for v in stories[0]["vector"]], k=2)
    assert len(hits) == 2


def test_store_reopens_existing_table(tmp_path: Any, stories: list[dict[str, Any]]) -> None:
    first = VectorStore(str(tmp_path / "lancedb"))
    first.upsert([_record(stories[0])])
    second = VectorStore(str(tmp_path / "lancedb"))
    assert second.count() == 1
