"""RSS and Atom adapter and collector task."""

from __future__ import annotations

import logging
from calendar import timegm
from datetime import UTC, datetime
from typing import Any

import feedparser  # type: ignore[import-untyped]
import httpx
from prefect import task
from prefect.tasks import exponential_backoff

from clarion.config import get_rss_feeds
from clarion.models import Story, now_utc
from clarion.urls import canonicalize_url

logger = logging.getLogger(__name__)


def _entry_published_at(entry: Any) -> datetime:
    parsed_date = entry.get("published_parsed") or entry.get("updated_parsed")
    if parsed_date is None:
        return now_utc()
    return datetime.fromtimestamp(timegm(parsed_date), tz=UTC)


def rss_entry_to_story(entry: Any, feed_url: str) -> Story | None:
    """Map a parsed RSS or Atom entry to a feed-namespaced Story."""
    title = entry.get("title")
    link = entry.get("link")
    if not title or not link:
        return None

    external_id = entry.get("id") or link
    return Story(
        source="rss",
        external_id=f"{feed_url}::{external_id}",
        title=str(title),
        url=str(link),
        canonical_url=canonicalize_url(str(link)),
        published_at=_entry_published_at(entry),
        metadata={
            "feed_url": feed_url,
            "author": entry.get("author"),
        },
    )


def _collect_rss_feeds(feed_urls: list[str]) -> list[Story]:
    """Fetch and parse each feed independently so a broken feed cannot stop the batch."""
    kept: list[Story] = []
    failed = 0
    dropped = 0

    for feed_url in feed_urls:
        try:
            response = httpx.get(feed_url, timeout=30.0)
            response.raise_for_status()
            parsed = feedparser.parse(response.content)
            if parsed.bozo and not parsed.entries:
                raise ValueError(f"invalid RSS/Atom feed: {feed_url}")
        except Exception:
            logger.exception("failed to fetch or parse feed url=%s", feed_url)
            failed += 1
            continue

        for entry in parsed.entries:
            try:
                story = rss_entry_to_story(entry, feed_url)
            except Exception:
                logger.exception("failed to adapt RSS/Atom entry feed=%s", feed_url)
                dropped += 1
                continue
            if story is None:
                dropped += 1
            else:
                kept.append(story)

    logger.info(
        "feeds=%d failed=%d kept=%d dropped=%d",
        len(feed_urls),
        failed,
        len(kept),
        dropped,
    )
    return kept


@task(retries=3, retry_delay_seconds=exponential_backoff(backoff_factor=2))
def collect_rss_feeds(feed_urls: list[str] | None = None) -> list[Story]:
    """Run RSS and Atom collection as a retryable Prefect task."""
    return _collect_rss_feeds(get_rss_feeds() if feed_urls is None else feed_urls)
