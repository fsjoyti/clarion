"""Minimal CLI for running each collector flow independently."""

from __future__ import annotations

import argparse

from clarion.flows.embed_stories import embed_stories_flow
from clarion.flows.group_stories import group_stories_flow
from clarion.flows.ingest_github import ingest_github_flow
from clarion.flows.ingest_hacker_news import ingest_hacker_news_flow
from clarion.flows.ingest_rss import ingest_rss_flow
from clarion.flows.reconcile_vectors import reconcile_vectors_flow


def main() -> None:
    """Dispatch a named flow without coupling its failure boundary to others."""
    parser = argparse.ArgumentParser(description="Run one Clarion flow.")
    parser.add_argument(
        "flow",
        choices=(
            "ingest_hacker_news",
            "ingest_github",
            "ingest_rss",
            "embed",
            "reconcile",
            "group",
        ),
    )
    selected = parser.parse_args().flow
    if selected == "ingest_hacker_news":
        result = ingest_hacker_news_flow()
    elif selected == "ingest_github":
        result = ingest_github_flow()
    elif selected == "ingest_rss":
        result = ingest_rss_flow()
    elif selected == "embed":
        result = embed_stories_flow()
    elif selected == "group":
        result = group_stories_flow()
    else:
        result = reconcile_vectors_flow()
    print(result)


if __name__ == "__main__":
    main()
