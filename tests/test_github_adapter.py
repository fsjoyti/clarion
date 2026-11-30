"""Tests for GitHub release adaptation."""

from __future__ import annotations

from typing import Any

from clarion.collectors.github import github_release_to_story

REPO = "pandas-dev/pandas"


def test_standard_release(load_fixture: Any) -> None:
    release = load_fixture("github/release_standard.json")
    story = github_release_to_story(release, REPO)
    assert story is not None
    assert story.source == "github"
    assert story.external_id == f"{REPO}@v3.1.1"
    assert story.title == "pandas 3.1.1"
    assert story.url == release["html_url"]
    assert story.canonical_url == release["html_url"]
    assert story.published_at.isoformat() == "2026-11-04T15:46:25+00:00"
    assert story.summary == release["body"]
    assert story.metadata["repo"] == REPO
    assert story.metadata["tag"] == "v3.1.1"
    assert story.metadata["author"] == release["author"]
    assert story.idempotency_key == f"github:{REPO}@v3.1.1"


def test_prerelease_is_kept(load_fixture: Any) -> None:
    release = load_fixture("github/release_prerelease.json")
    story = github_release_to_story(release, REPO)
    assert story is not None
    assert story.metadata["prerelease"] is True


def test_draft_is_dropped(load_fixture: Any) -> None:
    assert github_release_to_story(load_fixture("github/release_draft.json"), REPO) is None


def test_empty_name_falls_back_to_tag(load_fixture: Any) -> None:
    release = load_fixture("github/release_standard.json")
    release["name"] = ""
    story = github_release_to_story(release, REPO)
    assert story is not None
    assert story.title == release["tag_name"]


def test_missing_tag_is_dropped() -> None:
    assert (
        github_release_to_story(
            {"html_url": "https://github.com/example/repo/releases/tag/v1"},
            "example/repo",
        )
        is None
    )


def test_missing_url_is_dropped() -> None:
    assert github_release_to_story({"tag_name": "v1"}, "example/repo") is None


def test_release_summary_is_truncated() -> None:
    story = github_release_to_story(
        {
            "tag_name": "v1",
            "html_url": "https://github.com/example/repo/releases/tag/v1",
            "body": "x" * 501,
        },
        "example/repo",
    )
    assert story is not None
    assert story.summary == "x" * 500
