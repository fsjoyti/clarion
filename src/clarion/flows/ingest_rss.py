"""End-to-end RSS and Atom ingest flow."""

from __future__ import annotations

from collections.abc import Callable

from prefect import flow

from clarion.collectors.rss import collect_rss_feeds
from clarion.config import get_rss_feeds
from clarion.models import Story
from clarion.storage import get_connection, upsert_stories


def _run_rss_ingest(
    feed_urls: list[str],
    collector: Callable[[list[str]], list[Story]],
    db_path: str | None = None,
) -> dict[str, int]:
    """Collect feed entries then persist them through the shared idempotent store."""
    stories = collector(feed_urls)
    with get_connection(db_path) as conn:
        return upsert_stories(conn, stories)


@flow(name="ingest-rss")
def ingest_rss_flow(feed_urls: list[str] | None = None) -> dict[str, int]:
    """Run RSS and Atom ingestion independently from other sources."""
    return _run_rss_ingest(
        get_rss_feeds() if feed_urls is None else feed_urls,
        collect_rss_feeds,
    )


if __name__ == "__main__":
    print(ingest_rss_flow())
