"""End-to-end Hacker News ingest flow."""

from __future__ import annotations

from collections.abc import Callable

from prefect import flow

from clarion.collectors.hacker_news import collect_hn_stories
from clarion.models import Story
from clarion.storage import get_connection, upsert_stories


def _run_ingest(
    limit: int,
    collector: Callable[[int], list[Story]],
    db_path: str | None = None,
) -> dict[str, int]:
    """Collect then upsert so ingest logic can be tested without Prefect."""
    stories = collector(limit)
    with get_connection(db_path) as conn:
        return upsert_stories(conn, stories)


@flow(name="ingest-hacker-news")
def ingest_hacker_news_flow(limit: int = 50) -> dict[str, int]:
    """Thin Prefect shell that wires the HN collector into storage."""
    return _run_ingest(limit, collect_hn_stories)


if __name__ == "__main__":
    print(ingest_hacker_news_flow())
