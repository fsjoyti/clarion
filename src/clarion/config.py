"""Runtime configuration read from the environment at call time."""

from __future__ import annotations

import os


def get_db_path() -> str:
    """Resolve the DuckDB path so deploys can override without code changes."""
    return os.environ.get("CLARION_DB", "./data/clarion.duckdb")


def get_hn_limit() -> int:
    """Resolve the HN fetch limit so batch size is tunable per environment."""
    return int(os.environ.get("HN_LIMIT", "50"))


def get_hn_base() -> str:
    """Resolve the HN API base so tests can point at a local stub."""
    return os.environ.get("HN_BASE", "https://hacker-news.firebaseio.com/v0")


def get_github_repos() -> list[str]:
    """Resolve repositories so release collection can be configured per environment."""
    configured = os.environ.get("GITHUB_REPOS", "pandas-dev/pandas,python/cpython")
    return [repo.strip() for repo in configured.split(",") if repo.strip()]


def get_github_token() -> str | None:
    """Resolve an optional token to raise the GitHub API rate limit."""
    return os.environ.get("GITHUB_TOKEN") or None


def get_rss_feeds() -> list[str]:
    """Resolve feeds so RSS collection can be configured per environment."""
    configured = os.environ.get(
        "RSS_FEEDS",
        "https://simonwillison.net/atom/everything/,https://blog.python.org/feeds/posts/default",
    )
    return [feed.strip() for feed in configured.split(",") if feed.strip()]


def get_lancedb_path() -> str:
    """Resolve the LanceDB directory so vector storage location is deploy-tunable."""
    return os.environ.get("LANCEDB_PATH", "./data/lancedb")


def get_embedding_model_revision() -> str:
    """Resolve the pinned model revision so an upstream update cannot shift vectors silently."""
    return os.environ.get("EMBEDDING_MODEL_REVISION", "main")


def get_group_sim_threshold() -> float:
    """Resolve the grouping similarity cutoff so clustering is tunable per environment."""
    return float(os.environ.get("GROUP_SIM_THRESHOLD", "0.82"))
