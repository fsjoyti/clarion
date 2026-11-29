# Clarion

A developer-news digest: Hacker News, GitHub Releases, and RSS/Atom → DuckDB, scheduled with Prefect and idempotent by construction.

## Setup

Requires Python 3.12+ and [uv](https://docs.astral.sh/uv/).

```bash
uv sync --extra dev
```

## Ingest a source

Each source can be run independently:

```bash
uv run python -m clarion.flows.ingest_hacker_news
uv run python -m clarion.flows ingest_github
uv run python -m clarion.flows ingest_rss
```

Optional environment variables (read at call time):

| Variable       | Default                                                            |
|----------------|--------------------------------------------------------------------|
| `CLARION_DB`   | `./data/clarion.duckdb`                                            |
| `HN_LIMIT`     | `50`                                                               |
| `HN_BASE`      | `https://hacker-news.firebaseio.com/v0`                            |
| `GITHUB_REPOS` | `pandas-dev/pandas,python/cpython`                                 |
| `GITHUB_TOKEN` | unset (unauthenticated GitHub API access)                          |
| `RSS_FEEDS`    | `https://simonwillison.net/atom/everything/,https://blog.python.org/feeds/posts/default` |

## Tests

```bash
uv run pytest
uv run ruff check src tests
uv run mypy src
```

## How is this idempotent?

Re-running any collector is safe by construction — the upsert is keyed on `(source, external_id)`, so no batch, however many times replayed, can grow the table.
