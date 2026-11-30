"""GitHub Releases adapter and collector task."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import NotRequired, TypedDict

import httpx
from prefect import task
from prefect.tasks import exponential_backoff

from clarion.config import get_github_repos, get_github_token
from clarion.models import Story, now_utc
from clarion.urls import canonicalize_url

logger = logging.getLogger(__name__)


class RawGitHubRelease(TypedDict):
    id: NotRequired[int]
    tag_name: NotRequired[str]
    name: NotRequired[str]
    body: NotRequired[str]
    html_url: NotRequired[str]
    published_at: NotRequired[str | None]
    created_at: NotRequired[str | None]
    draft: NotRequired[bool]
    prerelease: NotRequired[bool]
    author: NotRequired[dict[str, object] | None]


def _release_published_at(release: RawGitHubRelease) -> datetime:
    for value in (release.get("published_at"), release.get("created_at")):
        if not value:
            continue
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            continue
        return parsed.replace(tzinfo=parsed.tzinfo or UTC).astimezone(UTC)
    return now_utc()


def github_release_to_story(release: RawGitHubRelease, repo: str) -> Story | None:
    """Map a public GitHub release to the shared Story contract."""
    tag = release.get("tag_name")
    url = release.get("html_url")
    if release.get("draft") or not tag or not url:
        return None

    body = release.get("body") or ""
    prerelease = bool(release.get("prerelease", False))
    metadata: dict[str, object] = {
        "repo": repo,
        "tag": tag,
        "prerelease": prerelease,
        "author": release.get("author"),
    }
    return Story(
        source="github",
        external_id=f"{repo}@{tag}",
        title=release.get("name") or tag,
        url=url,
        canonical_url=canonicalize_url(url),
        published_at=_release_published_at(release),
        metadata=metadata,
        summary=body[:500] or None,
    )


def _collect_github_releases(repos: list[str]) -> list[Story]:
    """Fetch releases per repository so one inaccessible repo cannot stop the batch."""
    token = get_github_token()
    headers = {"Accept": "application/vnd.github+json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"

    kept: list[Story] = []
    failed = 0
    dropped = 0
    with httpx.Client(timeout=30.0, headers=headers) as client:
        for repo in repos:
            try:
                response = client.get(f"https://api.github.com/repos/{repo}/releases?per_page=10")
                response.raise_for_status()
                releases: list[RawGitHubRelease] = response.json()
            except Exception:
                logger.exception("failed to fetch GitHub releases repo=%s", repo)
                failed += 1
                continue

            for release in releases:
                try:
                    story = github_release_to_story(release, repo)
                except Exception:
                    logger.exception("failed to adapt GitHub release repo=%s", repo)
                    dropped += 1
                    continue
                if story is None:
                    dropped += 1
                else:
                    kept.append(story)

    logger.info(
        "repos=%d failed=%d kept=%d dropped=%d",
        len(repos),
        failed,
        len(kept),
        dropped,
    )
    return kept


@task(retries=3, retry_delay_seconds=exponential_backoff(backoff_factor=2))
def collect_github_releases(repos: list[str] | None = None) -> list[Story]:
    """Run release collection as a retryable Prefect task."""
    return _collect_github_releases(get_github_repos() if repos is None else repos)
