"""Local sentence-transformers wrapper so vectors never depend on a remote API."""

from __future__ import annotations

import hashlib
import logging
from typing import Any

from clarion.config import get_embedding_model_revision
from clarion.models import Story

logger = logging.getLogger(__name__)

EMBEDDING_MODEL: str = "sentence-transformers/all-MiniLM-L6-v2"
EMBEDDING_DIM: int = 384

# One model per process: loading is expensive and re-loading invites drift.
_model: Any | None = None


def _get_model() -> Any:
    """Lazily load the pinned embedding model once per process."""
    global _model
    if _model is None:
        from sentence_transformers import SentenceTransformer

        revision = get_embedding_model_revision()
        logger.info("loading embedding model=%s revision=%s", EMBEDDING_MODEL, revision)
        _model = SentenceTransformer(EMBEDDING_MODEL, revision=revision, trust_remote_code=True)
    return _model


def embed_texts(texts: list[str], batch_size: int = 32) -> list[list[float]]:
    """Encode many texts in one batched pass so a run costs one encode call per batch."""
    if not texts:
        return []
    model = _get_model()
    vectors = model.encode(texts, batch_size=batch_size, show_progress_bar=False)
    return [[float(value) for value in vector] for vector in vectors]


def embed_text(text: str) -> list[float]:
    """Encode a single text through the batched path to keep one code route."""
    vectors = embed_texts([text])
    assert vectors, "embed_texts must return one vector per input text"
    return vectors[0]


def story_to_embedding_text(story: Story) -> str:
    """Embed title + summary only; raw payloads and urls add cross-source noise."""
    if story.summary:
        return f"{story.title}\n\n{story.summary}"
    return story.title


def compute_content_hash(title: str, summary: str | None) -> str:
    """Hash the embedded content so only title/summary edits trigger re-embedding."""
    payload = f"{title}\n{summary or ''}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()
