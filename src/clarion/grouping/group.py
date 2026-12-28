"""StoryGroup construction: deterministic ids so reruns of the same input agree."""

from __future__ import annotations

import hashlib
from typing import Literal

from pydantic import BaseModel

from clarion.models import Story


class StoryGroup(BaseModel):
    """One event as seen across sources; text fields stay None until spec 005 enriches them."""

    group_id: str
    member_keys: list[str]
    headline: str | None = None
    summary: str | None = None
    why_it_matters: str | None = None
    sources: list[str]
    uncertainty_flag: bool = False
    enrichment_status: Literal["pending", "ok", "failed"] = "pending"


def compute_group_id(member_keys: list[str]) -> str:
    """Hash sorted membership so a group survives reruns until its members change."""
    return hashlib.sha256(",".join(sorted(member_keys)).encode("utf-8")).hexdigest()


def build_group(cluster: list[str], stories_by_key: dict[str, Story]) -> StoryGroup:
    """Fold a cluster into a StoryGroup; KeyError on unknown keys keeps bugs loud early."""
    members = [stories_by_key[key] for key in cluster]
    return StoryGroup(
        group_id=compute_group_id(cluster),
        member_keys=sorted(cluster),
        sources=sorted({story.source for story in members}),
    )
