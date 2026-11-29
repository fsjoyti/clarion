"""Hacker News collector: raw item shape, adapter, and fetch task."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import NotRequired, TypedDict

import httpx
from prefect import task
from prefect.tasks import exponential_backoff

from clarion.config import get_hn_base
from clarion.models import Story, now_utc
from clarion.urls import canonicalize_url

logger = logging.getLogger(__name__)

_KEEP_TYPES = frozenset({"story", "job", "poll"})


class RawHNItem(TypedDict):
    id: int
    type: NotRequired[str]
    title: NotRequired[str]
    url: NotRequired[str]
    time: NotRequired[int]
    score: NotRequired[int]
    deleted: NotRequired[bool]
    dead: NotRequired[bool]


def hn_item_to_story(item: RawHNItem) -> Story | None:
    """Map a raw HN item to a Story, or None when it should be dropped."""
    if item.get("deleted") or item.get("dead"):
        return None

    hn_type = item.get("type")
    if hn_type not in _KEEP_TYPES:
        return None

    item_id = item["id"]
    url = item.get("url") or f"https://news.ycombinator.com/item?id={item_id}"
    title = item.get("title") or "(untitled)"
    epoch = item.get("time")
    published_at = datetime.fromtimestamp(epoch, tz=UTC) if epoch is not None else now_utc()

    metadata: dict[str, object] = {"hn_type": hn_type}
    if "score" in item:
        metadata["score"] = item["score"]

    return Story(
        source="hacker_news",
        external_id=str(item_id),
        title=title,
        url=url,
        canonical_url=canonicalize_url(url),
        published_at=published_at,
        metadata=metadata,
    )


def _collect_hn_stories(limit: int = 50) -> list[Story]:
    """Fetch recent HN items and adapt them into Stories."""
    base = get_hn_base().rstrip("/")
    kept: list[Story] = []
    dropped = 0

    with httpx.Client(timeout=30.0) as client:
        ids_resp = client.get(f"{base}/newstories.json")
        ids_resp.raise_for_status()
        ids: list[int] = ids_resp.json()[:limit]
        fetched = len(ids)

        for item_id in ids:
            try:
                resp = client.get(f"{base}/item/{item_id}.json")
                resp.raise_for_status()
                raw = resp.json()
                if raw is None:
                    dropped += 1
                    continue
                story = hn_item_to_story(raw)
                if story is None:
                    dropped += 1
                else:
                    kept.append(story)
            except Exception:
                logger.exception("failed to fetch or adapt HN item id=%s", item_id)
                dropped += 1

    logger.info("fetched=%d kept=%d dropped=%d", fetched, len(kept), dropped)
    return kept


@task(retries=3, retry_delay_seconds=exponential_backoff(backoff_factor=2))
def collect_hn_stories(limit: int = 50) -> list[Story]:
    """Prefect task shell around HN collection."""
    return _collect_hn_stories(limit)
