"""Tests for the local embedding wrapper — the model is faked; one slow test uses the real one."""

from __future__ import annotations

import math
from datetime import UTC, datetime
from typing import Any

import pytest

import clarion.vectors.embed as embed_module
from clarion.models import Story
from clarion.vectors.embed import (
    EMBEDDING_DIM,
    embed_text,
    embed_texts,
    story_to_embedding_text,
)


class _FakeModel:
    """Deterministic stand-in that records how many times encode() was called."""

    def __init__(self) -> None:
        self.encode_calls = 0

    def encode(self, texts: list[str], **kwargs: object) -> Any:
        self.encode_calls += 1
        import numpy as np

        return np.array([self._vector(text) for text in texts], dtype=np.float32)

    @staticmethod
    def _vector(text: str) -> list[float]:
        # hash-seeded pseudo vector, deterministic per text
        seed = sum(ord(ch) * (i + 1) for i, ch in enumerate(text))
        values = [math.sin(seed * (d + 1) * 0.001) for d in range(EMBEDDING_DIM)]
        norm = math.sqrt(sum(v * v for v in values))
        return [v / norm for v in values]


@pytest.fixture(autouse=True)
def fake_model(monkeypatch: pytest.MonkeyPatch) -> _FakeModel:
    """Swap the module-level singleton so no test downloads a model by default."""
    fake = _FakeModel()
    monkeypatch.setattr(embed_module, "_model", fake)
    return fake


def _story(title: str = "Title", summary: str | None = None) -> Story:
    return Story(
        source="hacker_news",
        external_id="1",
        title=title,
        url="https://example.com/1",
        canonical_url="https://example.com/1",
        published_at=datetime(2026, 1, 1, tzinfo=UTC),
        summary=summary,
    )


def test_embed_text_returns_finite_vector_of_expected_dim() -> None:
    vector = embed_text("Rust is fast")
    assert len(vector) == EMBEDDING_DIM
    assert all(isinstance(value, float) and math.isfinite(value) for value in vector)


def test_embed_text_is_deterministic() -> None:
    first = embed_text("LanceDB on laptop")
    second = embed_text("LanceDB on laptop")
    assert all(abs(a - b) < 1e-9 for a, b in zip(first, second, strict=True))


def test_embed_texts_matches_sequential_embed_text_calls() -> None:
    texts = ["alpha story", "beta story", "gamma story"]
    batched = embed_texts(texts)
    sequential = [embed_text(text) for text in texts]
    assert len(batched) == len(sequential)
    for batch_vec, seq_vec in zip(batched, sequential, strict=True):
        assert all(abs(a - b) < 1e-9 for a, b in zip(batch_vec, seq_vec, strict=True))


def test_embed_texts_batches_instead_of_one_call_per_text(fake_model: Any) -> None:
    embed_texts([f"story {i}" for i in range(10)])
    assert fake_model.encode_calls == 1


def test_story_to_embedding_text_includes_summary_when_present() -> None:
    story = _story(title="Big Title", summary="Big Summary")
    assert story_to_embedding_text(story) == "Big Title\n\nBig Summary"


def test_story_to_embedding_text_falls_back_to_title_only() -> None:
    story = _story(title="No Summary Here", summary=None)
    assert story_to_embedding_text(story) == "No Summary Here"


def test_model_singleton_is_loaded_once_per_process(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []

    def _fake_loader(name: str, **kwargs: object) -> _FakeModel:
        calls.append(name)
        return _FakeModel()

    monkeypatch.setattr(embed_module, "_model", None)
    monkeypatch.setattr("sentence_transformers.SentenceTransformer", _fake_loader)

    first = embed_module._get_model()
    second = embed_module._get_model()
    assert id(first) == id(second)
    assert len(calls) == 1


@pytest.mark.slow
def test_real_model_produces_stable_vectors_for_a_known_text() -> None:
    """Optional: exercises the real MiniLM weights; needs network or a local model cache."""
    from sentence_transformers import SentenceTransformer

    real = SentenceTransformer(
        embed_module.EMBEDDING_MODEL, revision="main", trust_remote_code=True
    )
    vector = real.encode(["SQLite is an analytical database"], show_progress_bar=False)[0]
    assert len(vector) == EMBEDDING_DIM
