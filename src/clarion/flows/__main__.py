"""Minimal CLI for running each collector flow independently."""

from __future__ import annotations

import argparse

from clarion.flows.ingest_github import ingest_github_flow
from clarion.flows.ingest_hacker_news import ingest_hacker_news_flow
from clarion.flows.ingest_rss import ingest_rss_flow


def main() -> None:
    """Dispatch a named source flow without coupling its failure boundary to others."""
    parser = argparse.ArgumentParser(description="Run one Clarion collector flow.")
    parser.add_argument(
        "flow",
        choices=("ingest_hacker_news", "ingest_github", "ingest_rss"),
    )
    selected = parser.parse_args().flow
    if selected == "ingest_hacker_news":
        result = ingest_hacker_news_flow()
    elif selected == "ingest_github":
        result = ingest_github_flow()
    else:
        result = ingest_rss_flow()
    print(result)


if __name__ == "__main__":
    main()
