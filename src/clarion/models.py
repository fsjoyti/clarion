"""Domain value objects shared across collectors and storage."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, computed_field


def now_utc() -> datetime:
    """Return the current UTC time as a tz-aware datetime."""
    return datetime.now(UTC)


class Story(BaseModel):
    """Immutable story record keyed by (source, external_id)."""

    model_config = ConfigDict(frozen=True)

    source: str
    external_id: str
    title: str
    url: str
    canonical_url: str
    published_at: datetime
    fetched_at: datetime = Field(default_factory=now_utc)
    metadata: dict[str, Any] = Field(default_factory=dict)
    summary: str | None = None

    @computed_field  # type: ignore[prop-decorator]
    @property
    def idempotency_key(self) -> str:
        return f"{self.source}:{self.external_id}"
