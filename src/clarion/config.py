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
