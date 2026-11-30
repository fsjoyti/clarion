"""End-to-end GitHub Releases ingest flow."""

from __future__ import annotations

from collections.abc import Callable

from prefect import flow

from clarion.collectors.github import collect_github_releases
from clarion.config import get_github_repos
from clarion.models import Story
from clarion.storage import get_connection, upsert_stories


def _run_github_ingest(
    repos: list[str],
    collector: Callable[[list[str]], list[Story]],
    db_path: str | None = None,
) -> dict[str, int]:
    """Collect releases then persist them through the shared idempotent store."""
    stories = collector(repos)
    with get_connection(db_path) as conn:
        return upsert_stories(conn, stories)


@flow(name="ingest-github-releases")
def ingest_github_flow(repos: list[str] | None = None) -> dict[str, int]:
    """Run GitHub release ingestion independently from other sources."""
    return _run_github_ingest(
        get_github_repos() if repos is None else repos,
        collect_github_releases,
    )


if __name__ == "__main__":
    print(ingest_github_flow())
